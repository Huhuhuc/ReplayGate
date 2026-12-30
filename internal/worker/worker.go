package worker

import (
	"context"
	"errors"
	"log/slog"
	"math/rand"
	"sync"
	"time"

	"github.com/Huhuhuc/ReplayGate/internal/executor"
	"github.com/Huhuhuc/ReplayGate/internal/metrics"
	"github.com/Huhuhuc/ReplayGate/internal/model"
	"github.com/Huhuhuc/ReplayGate/internal/store"
)

type Worker struct {
	Store       *store.Store
	Executor    executor.Executor
	Metrics     *metrics.Metrics
	Logger      *slog.Logger
	ID          string
	Lease       time.Duration
	Heartbeat   time.Duration
	Poll        time.Duration
	RetryBase   time.Duration
	RetryMax    time.Duration
	Concurrency int
}

func (w *Worker) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for i := 0; i < w.Concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.loop(ctx)
		}()
	}
	wg.Wait()
}

func (w *Worker) loop(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		task, err := w.Store.ClaimTask(ctx, w.ID, w.Lease)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			w.Logger.Error("claim failed", "worker", w.ID, "error", err)
			w.sleep(ctx, w.Poll)
			continue
		}
		if task == nil {
			w.sleep(ctx, w.Poll)
			continue
		}
		w.process(ctx, task)
	}
}

func (w *Worker) sleep(ctx context.Context, d time.Duration) {
	if d <= 0 {
		return
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

func (w *Worker) process(ctx context.Context, task *model.Task) {
	log := w.Logger.With("task_id", task.ID, "attempt", task.Attempts, "worker", w.ID)
	if task.Reclaimed {
		w.Metrics.IncLeaseReclaim()
	}
	if task.Attempts > 1 {
		w.Metrics.IncRetry()
	}
	if task.Attempts == 1 {
		w.Metrics.ObserveQueueWait(time.Since(task.CreatedAt))
	}
	log.Info("task claimed", "type", task.Type, "reclaimed", task.Reclaimed)
	if task.LeaseToken == nil {
		log.Error("claim returned no lease token")
		return
	}
	jobCtx, cancelJob := context.WithCancel(ctx)
	heartbeatDone := make(chan struct{})
	var hbWG sync.WaitGroup
	hbWG.Add(1)
	go func() {
		defer hbWG.Done()
		defer close(heartbeatDone)
		ticker := time.NewTicker(w.Heartbeat)
		defer ticker.Stop()
		for {
			select {
			case <-jobCtx.Done():
				return
			case <-ticker.C:
				hbCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				ok, err := w.Store.Heartbeat(hbCtx, task.ID, *task.LeaseToken, w.Lease)
				cancel()
				if err != nil {
					log.Warn("lease heartbeat failed", "error", err)
					continue
				}
				if !ok {
					log.Warn("lease lost; cancelling job")
					cancelJob()
					return
				}
			}
		}
	}()

	started := time.Now()
	result, execErr := w.Executor.Execute(jobCtx, *task)
	runDur := time.Since(started)
	jobCtxErr := jobCtx.Err()
	cancelJob()
	hbWG.Wait()
	_ = heartbeatDone
	parentCanceled := ctx.Err() != nil

	if execErr == nil {
		finishCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := w.Store.CompleteTask(finishCtx, task, result)
		cancel()
		if err != nil {
			if errors.Is(err, store.ErrLeaseLost) {
				log.Warn("lease lost before result commit; result discarded")
				return
			}
			log.Error("could not commit successful result", "error", err)
			return
		}
		w.Metrics.IncFinished(model.StateSucceeded)
		w.Metrics.ObserveRun(runDur)
		w.Metrics.ObserveE2E(time.Since(task.CreatedAt))
		log.Info("task succeeded", "duration_ms", runDur.Milliseconds())
		return
	}

	if parentCanceled {
		// Graceful shutdown: release this attempt without spending more retries.
		releaseCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := w.Store.ReleaseTask(releaseCtx, task, "worker_shutdown"); err != nil && !errors.Is(err, store.ErrLeaseLost) {
			log.Warn("release on shutdown failed", "error", err)
		}
		cancel()
		log.Info("task released due to worker shutdown")
		return
	}
	if jobCtxErr != nil && errors.Is(jobCtxErr, context.Canceled) {
		// jobCtx was canceled by the heartbeat goroutine after lease loss.
		log.Warn("job canceled after lease loss; result discarded")
		return
	}

	var he *executor.Error
	retryable := errors.As(execErr, &he) && he.Retryable
	code, message := "execution_error", execErr.Error()
	if errors.As(execErr, &he) {
		code, message = he.Code, he.Message
	}
	delay := w.backoff(task.Attempts)
	finishCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	terminal, err := w.Store.RetryTask(finishCtx, task, code, message, delay, retryable)
	cancel()
	if err != nil {
		if errors.Is(err, store.ErrLeaseLost) {
			log.Warn("lease lost while recording failure; ignored")
		} else {
			log.Error("could not record failure", "error", err)
		}
		return
	}
	w.Metrics.ObserveRun(runDur)
	if terminal {
		w.Metrics.IncFinished(model.StateFailed)
		log.Error("task failed", "code", code, "message", message)
	} else {
		log.Warn("task will retry", "code", code, "delay_ms", delay.Milliseconds(), "message", message)
	}
}

func (w *Worker) backoff(attempt int) time.Duration {
	d := w.RetryBase
	for i := 1; i < attempt && d < w.RetryMax; i++ {
		d *= 2
	}
	if d > w.RetryMax {
		d = w.RetryMax
	}
	if d <= 0 {
		return 0
	}
	// Small jitter avoids many retries waking at the same tick.
	if half := d / 4; half > 0 {
		d += time.Duration(rand.Int63n(int64(half) + 1))
	}
	return d
}
