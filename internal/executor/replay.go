package executor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/Huhuhuc/ReplayGate/internal/model"
)

type Executor interface {
	Execute(ctx context.Context, task model.Task) ([]byte, error)
}

// Error describes a handler failure. Retryable distinguishes infrastructure
// hiccups from a permanently invalid artifact.
type Error struct {
	Code      string
	Message   string
	Retryable bool
}

func (e *Error) Error() string { return e.Code + ": " + e.Message }

type ReplayVerifier struct {
	Bin         string
	ArtifactDir string
	Timeout     time.Duration
}

func isArtifactID(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, r := range s {
		if !((r >= '0' && r <= '9') || (r >= 'a' && r <= 'f')) {
			return false
		}
	}
	return true
}

func (r *ReplayVerifier) Execute(ctx context.Context, task model.Task) ([]byte, error) {
	var payload struct {
		ArtifactID string `json:"artifact_id"`
	}
	if err := json.Unmarshal(task.Payload, &payload); err != nil || !isArtifactID(payload.ArtifactID) {
		return nil, &Error{Code: "invalid_payload", Message: "artifact_id must be a 64-char lowercase sha256", Retryable: false}
	}
	path := filepath.Join(r.ArtifactDir, payload.ArtifactID)
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, &Error{Code: "artifact_missing", Message: "artifact file is missing", Retryable: false}
		}
		return nil, &Error{Code: "artifact_io", Message: err.Error(), Retryable: true}
	}
	h := sha256.New()
	_, copyErr := io.Copy(h, f)
	f.Close()
	if copyErr != nil {
		return nil, &Error{Code: "artifact_io", Message: copyErr.Error(), Retryable: true}
	}
	if hex.EncodeToString(h.Sum(nil)) != payload.ArtifactID {
		return nil, &Error{Code: "artifact_corrupt", Message: "stored content does not match its sha256", Retryable: false}
	}

	runCtx := ctx
	var cancel context.CancelFunc
	if r.Timeout > 0 {
		runCtx, cancel = context.WithTimeout(ctx, r.Timeout)
		defer cancel()
	}
	cmd := exec.CommandContext(runCtx, r.Bin, path, "quadtree")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err = cmd.Run()
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if errors.Is(runCtx.Err(), context.DeadlineExceeded) {
			return nil, &Error{Code: "timeout", Message: "replay verification exceeded its timeout", Retryable: true}
		}
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			return nil, &Error{Code: "invalid_record", Message: clip(strings.TrimSpace(stderr.String()), 300), Retryable: false}
		}
		return nil, &Error{Code: "executor_unavailable", Message: err.Error(), Retryable: true}
	}
	result, err := json.Marshal(map[string]any{
		"verified":      true,
		"artifact_id":   payload.ArtifactID,
		"replay_output": strings.TrimSpace(stdout.String()),
	})
	if err != nil {
		return nil, &Error{Code: "result_encoding", Message: err.Error(), Retryable: true}
	}
	return result, nil
}

func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}
