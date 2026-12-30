package tests

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/Huhuhuc/ReplayGate/internal/model"
	"github.com/Huhuhuc/ReplayGate/internal/store"
)

func testStore(t *testing.T) *store.Store {
	t.Helper()
	dsn := os.Getenv("TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("TEST_MYSQL_DSN not set")
	}
	ctx := context.Background()
	st, err := store.Open(ctx, dsn)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if err := st.Migrate(ctx); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if err := st.TruncateForTest(ctx); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	return st
}

func testTask(id, key string, maxAttempts int) *model.Task {
	now := time.Now().UTC()
	payload, _ := json.Marshal(map[string]string{"artifact_id": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"})
	return &model.Task{
		ID: id, TenantID: "tenant-a", Type: "replay.verify", Payload: payload,
		State: model.StateQueued, MaxAttempts: maxAttempts, NextRunAt: now,
		IdempotencyKey: key, RequestHash: sha256hex(key), CreatedAt: now, UpdatedAt: now,
	}
}

func sha256hex(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:])
}

func TestCreateTaskIsIdempotent(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	task := testTask("task-1", "idem-1", 3)
	created, fresh, err := st.CreateTask(ctx, task)
	if err != nil || !fresh || created.ID != "task-1" {
		t.Fatalf("first create: task=%v fresh=%v err=%v", created, fresh, err)
	}
	again := testTask("task-2", "idem-1", 3)
	existing, fresh, err := st.CreateTask(ctx, again)
	if err != nil || fresh || existing.ID != "task-1" || existing.RequestHash != task.RequestHash {
		t.Fatalf("duplicate create: task=%v fresh=%v err=%v", existing, fresh, err)
	}
	events, err := st.ListEvents(ctx, "task-1")
	if err != nil || len(events) != 1 || events[0].ToState != model.StateQueued {
		t.Fatalf("creation events: %+v err=%v", events, err)
	}
}

func TestClaimCompleteAndStaleWorker(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	task := testTask("task-lease", "idem-lease", 3)
	if _, _, err := st.CreateTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	claimed, err := st.ClaimTask(ctx, "worker-a", 400*time.Millisecond)
	if err != nil || claimed == nil || claimed.Attempts != 1 || claimed.LeaseToken == nil {
		t.Fatalf("claim: %+v err=%v", claimed, err)
	}
	none, err := st.ClaimTask(ctx, "worker-b", 400*time.Millisecond)
	if err != nil || none != nil {
		t.Fatalf("second claim should be empty: %+v err=%v", none, err)
	}
	// Let worker-a's lease expire. worker-b must be able to take over.
	time.Sleep(450 * time.Millisecond)
	reclaimed, err := st.ClaimTask(ctx, "worker-b", 2*time.Second)
	if err != nil || reclaimed == nil || reclaimed.ID != task.ID || reclaimed.Attempts != 2 || !reclaimed.Reclaimed {
		t.Fatalf("reclaim: %+v err=%v", reclaimed, err)
	}
	if *reclaimed.LeaseToken == *claimed.LeaseToken {
		t.Fatal("lease token must rotate")
	}
	if err := st.CompleteTask(ctx, claimed, []byte(`{"from":"stale"}`)); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("stale completion must fail: %v", err)
	}
	if err := st.CompleteTask(ctx, reclaimed, []byte(`{"verified":true}`)); err != nil {
		t.Fatalf("current completion: %v", err)
	}
	if err := st.CompleteTask(ctx, reclaimed, []byte(`{"verified":true}`)); !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("duplicate completion must fail: %v", err)
	}
	got, err := st.GetTask(ctx, "tenant-a", task.ID)
	if err != nil || got.State != model.StateSucceeded || got.Attempts != 2 {
		t.Fatalf("final task: %+v err=%v", got, err)
	}
	events, _ := st.ListEvents(ctx, task.ID)
	var states []string
	for _, e := range events {
		states = append(states, e.ToState)
	}
	want := []string{"queued", "running", "queued", "running", "succeeded"}
	if len(states) != len(want) {
		t.Fatalf("events: %v", states)
	}
	for i := range want {
		if states[i] != want[i] {
			t.Fatalf("event %d = %s, want %s", i, states[i], want[i])
		}
	}
}

func TestRetryBackoffAndExhaustion(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	task := testTask("task-retry", "idem-retry", 2)
	if _, _, err := st.CreateTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	first, _ := st.ClaimTask(ctx, "worker", time.Second)
	terminal, err := st.RetryTask(ctx, first, "timeout", "replay timed out", 300*time.Millisecond, true)
	if err != nil || terminal {
		t.Fatalf("first retry: terminal=%v err=%v", terminal, err)
	}
	if again, _ := st.ClaimTask(ctx, "worker", time.Second); again != nil {
		t.Fatalf("task should still be backing off, got %+v", again)
	}
	time.Sleep(350 * time.Millisecond)
	second, err := st.ClaimTask(ctx, "worker", time.Second)
	if err != nil || second == nil || second.Attempts != 2 {
		t.Fatalf("second claim: %+v err=%v", second, err)
	}
	terminal, err = st.RetryTask(ctx, second, "timeout", "again", time.Second, true)
	if err != nil || !terminal {
		t.Fatalf("second retry should exhaust: terminal=%v err=%v", terminal, err)
	}
	got, _ := st.GetTask(ctx, "tenant-a", task.ID)
	if got.State != model.StateFailed || got.Attempts != 2 || got.LastError == "" {
		t.Fatalf("failed final state: %+v", got)
	}
}

func TestExpiredLeaseExhaustionMarksFailed(t *testing.T) {
	st := testStore(t)
	ctx := context.Background()
	task := testTask("task-dead", "idem-dead", 1)
	if _, _, err := st.CreateTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	claimed, err := st.ClaimTask(ctx, "worker", 50*time.Millisecond)
	if err != nil || claimed == nil {
		t.Fatalf("claim: %+v err=%v", claimed, err)
	}
	time.Sleep(80 * time.Millisecond)
	next, err := st.ClaimTask(ctx, "worker-2", time.Second)
	if err != nil || next != nil {
		t.Fatalf("expected task to be marked failed, got %+v err=%v", next, err)
	}
	got, _ := st.GetTask(ctx, "tenant-a", task.ID)
	if got.State != model.StateFailed || got.Attempts != 1 {
		t.Fatalf("final: %+v", got)
	}
}
