package executor

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Huhuhuc/ReplayGate/internal/model"
)

func sampleTask(t *testing.T) (model.Task, string) {
	t.Helper()
	bin := os.Getenv("TEST_REPLAY_BIN")
	if bin == "" {
		t.Skip("TEST_REPLAY_BIN not set")
	}
	data, err := os.ReadFile(filepath.Join("..", "..", "testdata", "sample.gn"))
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	id := hex.EncodeToString(sum[:])
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, id), data, 0o600); err != nil {
		t.Fatal(err)
	}
	payload, _ := json.Marshal(map[string]string{"artifact_id": id})
	return model.Task{Type: "replay.verify", Payload: payload}, dir
}

func TestReplayVerifierSuccessAndInvalidRecord(t *testing.T) {
	task, dir := sampleTask(t)
	v := &ReplayVerifier{Bin: os.Getenv("TEST_REPLAY_BIN"), ArtifactDir: dir, Timeout: 10 * time.Second}
	result, err := v.Execute(context.Background(), task)
	if err != nil {
		t.Fatalf("valid replay: %v", err)
	}
	var got struct {
		Verified     bool   `json:"verified"`
		ReplayOutput string `json:"replay_output"`
	}
	if err := json.Unmarshal(result, &got); err != nil || !got.Verified || !strings.HasPrefix(got.ReplayOutput, "PASS replay") {
		t.Fatalf("result=%s decoded=%+v err=%v", result, got, err)
	}

	var payload struct {
		ArtifactID string `json:"artifact_id"`
	}
	_ = json.Unmarshal(task.Payload, &payload)
	bad := []byte("not a gn2 recording")
	badSum := sha256.Sum256(bad)
	badID := hex.EncodeToString(badSum[:])
	if err := os.WriteFile(filepath.Join(dir, badID), bad, 0o600); err != nil {
		t.Fatal(err)
	}
	task.Payload, _ = json.Marshal(map[string]string{"artifact_id": badID})
	_, err = v.Execute(context.Background(), task)
	var he *Error
	if !errors.As(err, &he) || he.Code != "invalid_record" || he.Retryable {
		t.Fatalf("invalid record error = %v", err)
	}
}

func TestReplayVerifierMissingAndCorruptArtifact(t *testing.T) {
	task, dir := sampleTask(t)
	v := &ReplayVerifier{Bin: os.Getenv("TEST_REPLAY_BIN"), ArtifactDir: dir, Timeout: 10 * time.Second}
	var payload struct {
		ArtifactID string `json:"artifact_id"`
	}
	_ = json.Unmarshal(task.Payload, &payload)
	if err := os.WriteFile(filepath.Join(dir, payload.ArtifactID), []byte("changed"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := v.Execute(context.Background(), task)
	var he *Error
	if !errors.As(err, &he) || he.Code != "artifact_corrupt" || he.Retryable {
		t.Fatalf("corrupt artifact error = %v", err)
	}
	_ = os.Remove(filepath.Join(dir, payload.ArtifactID))
	_, err = v.Execute(context.Background(), task)
	if !errors.As(err, &he) || he.Code != "artifact_missing" || he.Retryable {
		t.Fatalf("missing artifact error = %v", err)
	}
}
