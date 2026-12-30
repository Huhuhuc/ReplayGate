package httpapi

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/Huhuhuc/ReplayGate/internal/config"
	"github.com/Huhuhuc/ReplayGate/internal/metrics"
	"github.com/Huhuhuc/ReplayGate/internal/model"
	"github.com/Huhuhuc/ReplayGate/internal/ratelimit"
	"github.com/Huhuhuc/ReplayGate/internal/store"
)

const maxCreateBodyBytes = 64 << 10

var idempotencyKeyRe = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)

type Server struct {
	cfg     config.Config
	store   *store.Store
	limiter *ratelimit.Limiter
	metrics *metrics.Metrics
	log     *slog.Logger
	keys    map[string]string // sha256(token) hex -> tenant
	mux     *http.ServeMux
}

func New(cfg config.Config, st *store.Store, lim *ratelimit.Limiter, m *metrics.Metrics, log *slog.Logger) *Server {
	s := &Server{cfg: cfg, store: st, limiter: lim, metrics: m, log: log, keys: map[string]string{}, mux: http.NewServeMux()}
	for _, k := range cfg.APIKeys {
		sum := sha256.Sum256([]byte(k.Token))
		s.keys[hex.EncodeToString(sum[:])] = k.Tenant
	}
	s.routes()
	return s
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /healthz", s.handleHealthz)
	s.mux.HandleFunc("GET /readyz", s.handleReadyz)
	s.mux.HandleFunc("GET /metrics", s.handleMetrics)
	s.mux.HandleFunc("POST /v1/artifacts", s.handleUploadArtifact)
	s.mux.HandleFunc("POST /v1/tasks", s.handleCreateTask)
	s.mux.HandleFunc("GET /v1/tasks/{id}", s.handleGetTask)
	s.mux.HandleFunc("GET /v1/tasks/{id}/events", s.handleGetEvents)
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(b)
}

func (s *Server) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		reqID := randomHex(8)
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		sw.Header().Set("X-Request-ID", reqID)
		defer func() {
			if rec := recover(); rec != nil {
				s.log.Error("panic", "request_id", reqID, "panic", fmt.Sprint(rec))
				if sw.status == http.StatusOK {
					writeError(sw, http.StatusInternalServerError, "internal_error", "internal server error")
				}
			}
			s.metrics.ObserveHTTP(sw.status)
			s.log.Info("http_request", "request_id", reqID, "method", r.Method,
				"path", r.URL.Path, "status", sw.status, "duration_ms", time.Since(start).Milliseconds())
		}()
		s.mux.ServeHTTP(sw, r)
	})
}

func (s *Server) tenantFromRequest(r *http.Request) (string, bool) {
	token := ""
	if auth := r.Header.Get("Authorization"); strings.HasPrefix(auth, "Bearer ") {
		token = strings.TrimSpace(strings.TrimPrefix(auth, "Bearer "))
	}
	if token == "" {
		token = r.Header.Get("X-API-Key")
	}
	if token == "" {
		return "", false
	}
	sum := sha256.Sum256([]byte(token))
	tenant, ok := s.keys[hex.EncodeToString(sum[:])]
	return tenant, ok
}

func (s *Server) requireTenant(w http.ResponseWriter, r *http.Request) (string, bool) {
	tenant, ok := s.tenantFromRequest(r)
	if !ok {
		writeError(w, http.StatusUnauthorized, "unauthorized", "valid API key required")
		return "", false
	}
	return tenant, true
}

func (s *Server) allow(w http.ResponseWriter, r *http.Request, tenant string) bool {
	ok, fallback := s.limiter.Allow(r.Context(), tenant)
	if !ok {
		s.metrics.IncRateLimited(fallback)
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusTooManyRequests, "rate_limited", "tenant token bucket is empty")
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]any{"error": map[string]string{"code": code, "message": message}})
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	if err := s.store.Ping(ctx); err != nil {
		writeError(w, http.StatusServiceUnavailable, "not_ready", "mysql unavailable")
		return
	}
	redisStatus := "ok"
	if !s.limiter.Healthy(ctx) {
		redisStatus = "unavailable_fallback"
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "mysql": "ok", "redis": redisStatus})
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	states, err := s.store.StateCounts(ctx)
	if err != nil {
		s.log.Warn("state counts unavailable for metrics", "error", err)
		states = map[string]int64{}
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	s.metrics.WritePrometheus(w, states)
}

func (s *Server) handleUploadArtifact(w http.ResponseWriter, r *http.Request) {
	tenant, ok := s.requireTenant(w, r)
	if !ok {
		return
	}
	if !s.allow(w, r, tenant) {
		return
	}
	body := http.MaxBytesReader(w, r.Body, s.cfg.MaxArtifactBytes)
	data, err := io.ReadAll(body)
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			writeError(w, http.StatusRequestEntityTooLarge, "artifact_too_large", "artifact exceeds configured size limit")
		} else {
			writeError(w, http.StatusBadRequest, "invalid_body", err.Error())
		}
		return
	}
	if len(data) == 0 {
		writeError(w, http.StatusBadRequest, "empty_artifact", "artifact body must not be empty")
		return
	}
	sum := sha256.Sum256(data)
	id := hex.EncodeToString(sum[:])
	if err := s.writeArtifact(id, data); err != nil {
		s.log.Error("artifact write failed", "error", err)
		writeError(w, http.StatusInternalServerError, "artifact_store_error", "could not store artifact")
		return
	}
	created, err := s.store.UpsertArtifact(r.Context(), id, int64(len(data)))
	if err != nil {
		s.log.Error("artifact metadata write failed", "error", err)
		writeError(w, http.StatusInternalServerError, "storage_error", "could not record artifact")
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"id": id, "sha256": id, "size": len(data), "created": created})
}

func (s *Server) writeArtifact(id string, data []byte) error {
	if err := os.MkdirAll(s.cfg.ArtifactDir, 0o755); err != nil {
		return err
	}
	final := filepath.Join(s.cfg.ArtifactDir, id)
	if _, err := os.Stat(final); err == nil {
		return nil
	}
	f, err := os.CreateTemp(s.cfg.ArtifactDir, "upload-*.tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, final); err != nil {
		if _, statErr := os.Stat(final); statErr == nil {
			return nil
		}
		return err
	}
	return nil
}

type createTaskRequest struct {
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

type replayPayload struct {
	ArtifactID string `json:"artifact_id"`
}

func decodeStrict(data []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return errors.New("request must contain exactly one JSON value")
	}
	return nil
}

func isArtifactID(s string) bool {
	if len(s) != 64 {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil && strings.ToLower(s) == s
}

func (s *Server) handleCreateTask(w http.ResponseWriter, r *http.Request) {
	tenant, ok := s.requireTenant(w, r)
	if !ok {
		return
	}
	key := r.Header.Get("Idempotency-Key")
	if !idempotencyKeyRe.MatchString(key) {
		writeError(w, http.StatusBadRequest, "invalid_idempotency_key", "Idempotency-Key is required: 1..128 chars of [A-Za-z0-9._:-]")
		return
	}
	body := http.MaxBytesReader(w, r.Body, maxCreateBodyBytes)
	data, err := io.ReadAll(body)
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			writeError(w, http.StatusRequestEntityTooLarge, "body_too_large", "request body exceeds 64 KiB")
		} else {
			writeError(w, http.StatusBadRequest, "invalid_body", err.Error())
		}
		return
	}
	var req createTaskRequest
	if err := decodeStrict(data, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", err.Error())
		return
	}
	if req.Type != "replay.verify" {
		writeError(w, http.StatusBadRequest, "unsupported_task_type", "supported type: replay.verify")
		return
	}
	var pp replayPayload
	if len(req.Payload) == 0 || decodeStrict(req.Payload, &pp) != nil || !isArtifactID(pp.ArtifactID) {
		writeError(w, http.StatusBadRequest, "invalid_payload", "payload must contain a 64-char lowercase sha256 artifact_id")
		return
	}
	if !s.allow(w, r, tenant) {
		return
	}
	canonical, _ := json.Marshal(pp)
	reqSum := sha256.Sum256(append([]byte(req.Type+"\n"), canonical...))
	requestHash := hex.EncodeToString(reqSum[:])

	existing, err := s.store.GetTaskByIdempotency(r.Context(), tenant, key)
	if err == nil {
		if existing.RequestHash != requestHash {
			writeError(w, http.StatusConflict, "idempotency_conflict", "Idempotency-Key was already used with a different request")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"task": existing, "created": false})
		return
	}
	if !errors.Is(err, store.ErrNotFound) {
		s.log.Error("idempotency lookup failed", "error", err)
		writeError(w, http.StatusInternalServerError, "storage_error", "storage lookup failed")
		return
	}
	inflight, err := s.store.InflightCount(r.Context(), tenant)
	if err != nil {
		s.log.Error("inflight count failed", "error", err)
		writeError(w, http.StatusInternalServerError, "storage_error", "storage lookup failed")
		return
	}
	if inflight >= s.cfg.MaxInflightPerTenant {
		writeError(w, http.StatusTooManyRequests, "queue_full", "tenant inflight task quota exceeded")
		return
	}
	okArtifact, err := s.store.ArtifactExists(r.Context(), pp.ArtifactID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "storage_error", "artifact lookup failed")
		return
	}
	if !okArtifact {
		writeError(w, http.StatusUnprocessableEntity, "artifact_not_found", "upload the artifact before creating a task")
		return
	}
	now := time.Now().UTC()
	task := &model.Task{
		ID:             randomHex(16),
		TenantID:       tenant,
		Type:           req.Type,
		Payload:        canonical,
		State:          model.StateQueued,
		MaxAttempts:    s.cfg.MaxAttempts,
		NextRunAt:      now,
		IdempotencyKey: key,
		RequestHash:    requestHash,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	saved, created, err := s.store.CreateTask(r.Context(), task)
	if err != nil {
		s.log.Error("create task failed", "error", err)
		writeError(w, http.StatusInternalServerError, "storage_error", "could not create task")
		return
	}
	if !created && saved.RequestHash != requestHash {
		writeError(w, http.StatusConflict, "idempotency_conflict", "Idempotency-Key was already used with a different request")
		return
	}
	if created {
		s.metrics.IncCreated()
		writeJSON(w, http.StatusAccepted, map[string]any{"task": saved, "created": true})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"task": saved, "created": false})
}

func (s *Server) handleGetTask(w http.ResponseWriter, r *http.Request) {
	tenant, ok := s.requireTenant(w, r)
	if !ok {
		return
	}
	task, err := s.store.GetTask(r.Context(), tenant, r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "task not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "storage_error", "task lookup failed")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"task": task})
}

func (s *Server) handleGetEvents(w http.ResponseWriter, r *http.Request) {
	tenant, ok := s.requireTenant(w, r)
	if !ok {
		return
	}
	task, err := s.store.GetTask(r.Context(), tenant, r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "not_found", "task not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "storage_error", "task lookup failed")
		return
	}
	events, err := s.store.ListEvents(r.Context(), task.ID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "storage_error", "event lookup failed")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": events})
}

func randomHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}
