package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/Huhuhuc/ReplayGate/internal/config"
	"github.com/Huhuhuc/ReplayGate/internal/executor"
	"github.com/Huhuhuc/ReplayGate/internal/httpapi"
	"github.com/Huhuhuc/ReplayGate/internal/metrics"
	"github.com/Huhuhuc/ReplayGate/internal/ratelimit"
	"github.com/Huhuhuc/ReplayGate/internal/store"
	"github.com/Huhuhuc/ReplayGate/internal/worker"
)

const usage = `ReplayGate - asynchronous task execution with leases and idempotent commits

Usage:
  replaygate all      run HTTP API and worker in one process (demo/local mode)
  replaygate api      run the HTTP API
  replaygate worker   run workers (scrape WORKER_METRICS_ADDR if set)
  replaygate migrate  create database tables and exit
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)
	cfg, err := config.Load()
	if err != nil {
		logger.Error("invalid configuration", "error", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	switch os.Args[1] {
	case "migrate":
		st, err := connectStore(ctx, cfg, logger)
		if err == nil {
			defer st.Close()
		}
	case "api":
		err = runAPI(ctx, cfg, logger)
	case "worker":
		err = runWorker(ctx, cfg, logger)
	case "all":
		err = runAll(ctx, cfg, logger)
	default:
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	if err != nil {
		logger.Error("replaygate stopped with error", "error", err)
		os.Exit(1)
	}
}

func connectStore(ctx context.Context, cfg config.Config, logger *slog.Logger) (*store.Store, error) {
	deadline := time.Now().Add(45 * time.Second)
	var lastErr error
	for {
		st, err := store.Open(ctx, cfg.MySQLDSN)
		if err == nil {
			migrateCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			err = st.Migrate(migrateCtx)
			cancel()
			if err == nil {
				return st, nil
			}
			st.Close()
		}
		lastErr = err
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("mysql unavailable: %w", lastErr)
		}
		logger.Warn("waiting for mysql", "error", lastErr)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

func newLimiter(cfg config.Config) *ratelimit.Limiter {
	return ratelimit.New(cfg.RedisAddr, cfg.RedisPassword, cfg.RateLimitRPS, cfg.RateLimitBurst)
}

func newWorker(cfg config.Config, st *store.Store, m *metrics.Metrics, logger *slog.Logger) *worker.Worker {
	id := os.Getenv("WORKER_ID")
	if id == "" {
		host, _ := os.Hostname()
		id = fmt.Sprintf("%s-%d", host, os.Getpid())
	}
	return &worker.Worker{
		Store:       st,
		Executor:    &executor.ReplayVerifier{Bin: cfg.ReplayBin, ArtifactDir: cfg.ArtifactDir, Timeout: cfg.TaskTimeout},
		Metrics:     m,
		Logger:      logger,
		ID:          id,
		Lease:       cfg.LeaseDuration,
		Heartbeat:   cfg.HeartbeatInterval,
		Poll:        cfg.WorkerPollInterval,
		RetryBase:   cfg.RetryBase,
		RetryMax:    cfg.RetryMax,
		Concurrency: cfg.WorkerConcurrency,
	}
}

func serveAPI(ctx context.Context, cfg config.Config, st *store.Store, lim *ratelimit.Limiter, m *metrics.Metrics, logger *slog.Logger) error {
	srv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           httpapi.New(cfg, st, lim, m, logger).Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	errCh := make(chan error, 1)
	go func() {
		logger.Info("http api listening", "addr", cfg.ListenAddr)
		errCh <- srv.ListenAndServe()
	}()
	select {
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return srv.Shutdown(shutdownCtx)
	}
}

func runAPI(ctx context.Context, cfg config.Config, logger *slog.Logger) error {
	st, err := connectStore(ctx, cfg, logger)
	if err != nil {
		return err
	}
	defer st.Close()
	lim := newLimiter(cfg)
	defer lim.Close()
	return serveAPI(ctx, cfg, st, lim, metrics.New(), logger)
}

func serveAuxMetrics(ctx context.Context, addr string, st *store.Store, m *metrics.Metrics) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		cctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		states, _ := st.StateCounts(cctx)
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		m.WritePrometheus(w, states)
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok\n"))
	})
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 3 * time.Second}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("worker metrics server failed", "error", err)
		}
	}()
}

func runWorker(ctx context.Context, cfg config.Config, logger *slog.Logger) error {
	st, err := connectStore(ctx, cfg, logger)
	if err != nil {
		return err
	}
	defer st.Close()
	m := metrics.New()
	if cfg.WorkerMetricsAddr != "" {
		serveAuxMetrics(ctx, cfg.WorkerMetricsAddr, st, m)
	}
	w := newWorker(cfg, st, m, logger)
	logger.Info("worker started", "worker_id", w.ID, "concurrency", w.Concurrency)
	w.Run(ctx)
	return nil
}

func runAll(ctx context.Context, cfg config.Config, logger *slog.Logger) error {
	st, err := connectStore(ctx, cfg, logger)
	if err != nil {
		return err
	}
	defer st.Close()
	lim := newLimiter(cfg)
	defer lim.Close()
	m := metrics.New()
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()
	var wg sync.WaitGroup
	w := newWorker(cfg, st, m, logger)
	wg.Add(1)
	go func() {
		defer wg.Done()
		logger.Info("worker started", "worker_id", w.ID, "concurrency", w.Concurrency)
		w.Run(runCtx)
	}()
	err = serveAPI(ctx, cfg, st, lim, m, logger)
	cancelRun()
	wg.Wait()
	return err
}
