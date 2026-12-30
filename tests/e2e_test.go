package tests

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Huhuhuc/ReplayGate/internal/config"
	"github.com/Huhuhuc/ReplayGate/internal/executor"
	"github.com/Huhuhuc/ReplayGate/internal/httpapi"
	"github.com/Huhuhuc/ReplayGate/internal/metrics"
	"github.com/Huhuhuc/ReplayGate/internal/model"
	"github.com/Huhuhuc/ReplayGate/internal/ratelimit"
	"github.com/Huhuhuc/ReplayGate/internal/store"
	"github.com/Huhuhuc/ReplayGate/internal/worker"
)

func doJSON(t *testing.T, client *http.Client, method, url, token, idem string, body []byte) (int, map[string]any) {
	t.Helper()
	req, err := http.NewRequest(method, url, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Idempotency-Key", idem)
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var out map[string]any
	_ = json.Unmarshal(raw, &out)
	if resp.StatusCode >= 500 {
		t.Fatalf("%s %s: status=%d body=%s", method, url, resp.StatusCode, raw)
	}
	return resp.StatusCode, out
}

func TestEndToEndTaskLifecycle(t *testing.T) {
	dsn := os.Getenv("TEST_MYSQL_DSN")
	redisAddr := os.Getenv("TEST_REDIS_ADDR")
	replayBin := os.Getenv("TEST_REPLAY_BIN")
	if dsn == "" || redisAddr == "" || replayBin == "" {
		t.Skip("TEST_MYSQL_DSN, TEST_REDIS_ADDR and TEST_REPLAY_BIN are required")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	st, err := store.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if err := st.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := st.TruncateForTest(ctx); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := config.Config{
		ArtifactDir: dir, MaxArtifactBytes: 1 << 20, MaxAttempts: 3,
		MaxInflightPerTenant: 100, LeaseDuration: 5 * time.Second,
		HeartbeatInterval: time.Second, RetryBase: 50 * time.Millisecond,
		RetryMax: time.Second, TaskTimeout: 10 * time.Second, WorkerPollInterval: 20 * time.Millisecond,
		APIKeys: []config.APIKey{{Tenant: "tenant-a", Token: "key-a"}, {Tenant: "tenant-b", Token: "key-b"}},
	}
	lim := ratelimit.New(redisAddr, "", 1000, 1000)
	defer lim.Close()
	m := metrics.New()
	srv := httptest.NewServer(httpapi.New(cfg, st, lim, m, logger).Handler())
	defer srv.Close()
	w := &worker.Worker{
		Store: st, Executor: &executor.ReplayVerifier{Bin: replayBin, ArtifactDir: dir, Timeout: 10 * time.Second},
		Metrics: m, Logger: logger, ID: "e2e-worker", Lease: 5 * time.Second,
		Heartbeat: time.Second, Poll: 20 * time.Millisecond, RetryBase: 50 * time.Millisecond,
		RetryMax: time.Second, Concurrency: 2,
	}
	go w.Run(ctx)
	client := srv.Client()

	sample, err := os.ReadFile(filepath.Join("..", "testdata", "sample.gn"))
	if err != nil {
		t.Fatal(err)
	}
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/artifacts", bytes.NewReader(sample))
	req.Header.Set("Authorization", "Bearer key-a")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var upload struct {
		ID   string `json:"id"`
		Size int    `json:"size"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&upload)
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated || upload.ID == "" {
		t.Fatalf("upload status=%d id=%q", resp.StatusCode, upload.ID)
	}
	sum := sha256.Sum256(sample)
	if upload.ID != hex.EncodeToString(sum[:]) {
		t.Fatalf("artifact id mismatch")
	}

	body, _ := json.Marshal(map[string]any{"type": "replay.verify", "payload": map[string]string{"artifact_id": upload.ID}})
	status, out := doJSON(t, client, http.MethodPost, srv.URL+"/v1/tasks", "key-a", "e2e-idem-1", body)
	if status != http.StatusAccepted {
		t.Fatalf("create status=%d out=%v", status, out)
	}
	taskObj := out["task"].(map[string]any)
	id := taskObj["id"].(string)
	status, out = doJSON(t, client, http.MethodPost, srv.URL+"/v1/tasks", "key-a", "e2e-idem-1", body)
	if status != http.StatusOK || out["created"] != false || out["task"].(map[string]any)["id"] != id {
		t.Fatalf("duplicate idempotency: status=%d out=%v", status, out)
	}
	status, _ = doJSON(t, client, http.MethodPost, srv.URL+"/v1/tasks", "key-a", "e2e-idem-1",
		[]byte(`{"type":"replay.verify","payload":{"artifact_id":"`+regexpAllZero+`"}}`))
	if status != http.StatusConflict {
		t.Fatalf("idempotency conflict status=%d", status)
	}
	status, out = doJSON(t, client, http.MethodGet, srv.URL+"/v1/tasks/"+id, "key-b", "", nil)
	if status != http.StatusNotFound {
		t.Fatalf("cross-tenant read status=%d", status)
	}
	deadline := time.Now().Add(15 * time.Second)
	var final map[string]any
	for time.Now().Before(deadline) {
		_, out = doJSON(t, client, http.MethodGet, srv.URL+"/v1/tasks/"+id, "key-a", "", nil)
		final = out["task"].(map[string]any)
		if final["state"] == model.StateSucceeded || final["state"] == model.StateFailed {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if final["state"] != model.StateSucceeded {
		t.Fatalf("task did not succeed: %v", final)
	}
	resultJSON, _ := json.Marshal(final["result"])
	if !bytes.Contains(resultJSON, []byte(`"verified":true`)) || !bytes.Contains(resultJSON, []byte("PASS replay")) {
		t.Fatalf("unexpected result: %s", resultJSON)
	}
	_, out = doJSON(t, client, http.MethodGet, srv.URL+"/v1/tasks/"+id+"/events", "key-a", "", nil)
	events := out["events"].([]any)
	if len(events) != 3 {
		t.Fatalf("expected 3 events (queued, running, succeeded), got %d: %v", len(events), events)
	}
	resp, err = client.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	rawMetrics, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !bytes.Contains(rawMetrics, []byte("replaygate_tasks_succeeded_total 1")) {
		t.Fatalf("metrics missing success counter: %s", rawMetrics)
	}
}

const regexpAllZero = "0000000000000000000000000000000000000000000000000000000000000000"
