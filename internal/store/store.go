package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/Huhuhuc/ReplayGate/internal/model"
)

//go:embed schema.sql
var schemaSQL string

var (
	ErrNotFound  = errors.New("not found")
	ErrLeaseLost = errors.New("lease lost")
)

type Store struct {
	db *sql.DB
}

func Open(ctx context.Context, dsn string) (*Store, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(24)
	db.SetMaxIdleConns(12)
	db.SetConnMaxLifetime(10 * time.Minute)
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db: db}, nil
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) Ping(ctx context.Context) error { return s.db.PingContext(ctx) }

func (s *Store) Migrate(ctx context.Context) error {
	for _, stmt := range strings.Split(schemaSQL, ";") {
		stmt = strings.TrimSpace(stmt)
		if stmt == "" {
			continue
		}
		if _, err := s.db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("migrate: %w", err)
		}
	}
	return nil
}

func (s *Store) TruncateForTest(ctx context.Context) error {
	if _, err := s.db.ExecContext(ctx, "TRUNCATE TABLE task_events"); err != nil {
		return err
	}
	if _, err := s.db.ExecContext(ctx, "TRUNCATE TABLE tasks"); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, "TRUNCATE TABLE artifacts")
	return err
}

const taskColumns = `id, tenant_id, task_type, payload, state, attempts, max_attempts,
	next_run_at, lease_owner, lease_token, lease_until, result, last_error,
	idempotency_key, request_hash, created_at, updated_at, finished_at`

type scanner interface {
	Scan(dest ...any) error
}

func scanTask(row scanner) (*model.Task, error) {
	t := new(model.Task)
	var payload, result []byte
	var leaseOwner, leaseToken sql.NullString
	var lastError string
	var leaseUntil, finishedAt sql.NullTime
	err := row.Scan(
		&t.ID, &t.TenantID, &t.Type, &payload, &t.State, &t.Attempts, &t.MaxAttempts,
		&t.NextRunAt, &leaseOwner, &leaseToken, &leaseUntil, &result, &lastError,
		&t.IdempotencyKey, &t.RequestHash, &t.CreatedAt, &t.UpdatedAt, &finishedAt,
	)
	if err != nil {
		return nil, err
	}
	t.Payload = payload
	t.Result = result
	t.LastError = lastError
	if leaseOwner.Valid {
		t.LeaseOwner = &leaseOwner.String
	}
	if leaseToken.Valid {
		t.LeaseToken = &leaseToken.String
	}
	if leaseUntil.Valid {
		t.LeaseUntil = &leaseUntil.Time
	}
	if finishedAt.Valid {
		t.FinishedAt = &finishedAt.Time
	}
	return t, nil
}

func (s *Store) GetTask(ctx context.Context, tenant, id string) (*model.Task, error) {
	t, err := scanTask(s.db.QueryRowContext(ctx,
		"SELECT "+taskColumns+" FROM tasks WHERE id = ? AND tenant_id = ?", id, tenant))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return t, err
}

func (s *Store) GetTaskByIdempotency(ctx context.Context, tenant, key string) (*model.Task, error) {
	t, err := scanTask(s.db.QueryRowContext(ctx,
		"SELECT "+taskColumns+" FROM tasks WHERE tenant_id = ? AND idempotency_key = ?", tenant, key))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return t, err
}

// CreateTask inserts the task and its creation event in one transaction.
// An existing (tenant, idempotency_key) returns the existing task and created=false.
func (s *Store) CreateTask(ctx context.Context, t *model.Task) (*model.Task, bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `INSERT INTO tasks
		(id, tenant_id, task_type, payload, state, attempts, max_attempts, next_run_at,
		 idempotency_key, request_hash, created_at, updated_at)
		VALUES (?, ?, ?, ?, 'queued', 0, ?, ?, ?, ?, ?, ?)`,
		t.ID, t.TenantID, t.Type, string(t.Payload), t.MaxAttempts, t.NextRunAt,
		t.IdempotencyKey, t.RequestHash, t.CreatedAt, t.UpdatedAt)
	if err != nil {
		var me *mysql.MySQLError
		if errors.As(err, &me) && me.Number == 1062 {
			if err := tx.Rollback(); err != nil {
				return nil, false, err
			}
			existing, getErr := s.GetTaskByIdempotency(ctx, t.TenantID, t.IdempotencyKey)
			return existing, false, getErr
		}
		return nil, false, err
	}
	if err := insertEvent(ctx, tx, t.ID, 0, "", model.StateQueued, map[string]any{"type": t.Type}); err != nil {
		return nil, false, err
	}
	if err := tx.Commit(); err != nil {
		return nil, false, err
	}
	t.State = model.StateQueued
	return t, true, nil
}

type sqlExecer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func insertEvent(ctx context.Context, ex sqlExecer, taskID string, attempt int, fromState, toState string, detail any) error {
	var from any
	if fromState != "" {
		from = fromState
	}
	var detailJSON any
	if detail != nil {
		b, err := json.Marshal(detail)
		if err != nil {
			return err
		}
		detailJSON = string(b)
	}
	_, err := ex.ExecContext(ctx, `INSERT INTO task_events
		(task_id, attempt, from_state, to_state, detail, created_at)
		VALUES (?, ?, ?, ?, ?, UTC_TIMESTAMP(6))`, taskID, attempt, from, toState, detailJSON)
	return err
}

func (s *Store) ListEvents(ctx context.Context, taskID string) ([]model.TaskEvent, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, task_id, attempt, from_state, to_state, detail, created_at
		FROM task_events WHERE task_id = ? ORDER BY id`, taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var events []model.TaskEvent
	for rows.Next() {
		var e model.TaskEvent
		var from sql.NullString
		var detail []byte
		if err := rows.Scan(&e.ID, &e.TaskID, &e.Attempt, &from, &e.ToState, &detail, &e.CreatedAt); err != nil {
			return nil, err
		}
		if from.Valid {
			e.FromState = &from.String
		}
		e.Detail = detail
		events = append(events, e)
	}
	return events, rows.Err()
}

func (s *Store) UpsertArtifact(ctx context.Context, id string, size int64) (bool, error) {
	res, err := s.db.ExecContext(ctx, `INSERT IGNORE INTO artifacts (id, size_bytes, created_at)
		VALUES (?, ?, UTC_TIMESTAMP(6))`, id, size)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n == 1, nil
}

func (s *Store) ArtifactExists(ctx context.Context, id string) (bool, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT 1 FROM artifacts WHERE id = ?`, id).Scan(&n)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

func (s *Store) InflightCount(ctx context.Context, tenant string) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM tasks WHERE tenant_id = ? AND state IN ('queued','running')`, tenant).Scan(&n)
	return n, err
}

func (s *Store) StateCounts(ctx context.Context) (map[string]int64, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT state, COUNT(*) FROM tasks GROUP BY state`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int64{}
	for rows.Next() {
		var state string
		var n int64
		if err := rows.Scan(&state, &n); err != nil {
			return nil, err
		}
		out[state] = n
	}
	return out, rows.Err()
}

func randomHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

// ClaimTask atomically claims one eligible task. A task whose lease has expired
// is requeued first (and re-claimed in the same transaction when retries remain),
// or marked failed when its attempts are exhausted.
func (s *Store) ClaimTask(ctx context.Context, workerID string, lease time.Duration) (*model.Task, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	row := tx.QueryRowContext(ctx, `SELECT `+taskColumns+` FROM tasks
		WHERE (state = 'queued' AND next_run_at <= UTC_TIMESTAMP(6))
		   OR (state = 'running' AND lease_until < UTC_TIMESTAMP(6))
		ORDER BY next_run_at, id
		LIMIT 1 FOR UPDATE SKIP LOCKED`)
	t, err := scanTask(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	reclaimed := false
	if t.State == model.StateRunning {
		reclaimed = true
		if t.Attempts >= t.MaxAttempts {
			if _, err := tx.ExecContext(ctx, `UPDATE tasks SET state='failed',
				last_error='lease expired after max attempts', lease_owner=NULL, lease_token=NULL,
				lease_until=NULL, finished_at=UTC_TIMESTAMP(6), updated_at=UTC_TIMESTAMP(6)
				WHERE id=?`, t.ID); err != nil {
				return nil, err
			}
			if err := insertEvent(ctx, tx, t.ID, t.Attempts, model.StateRunning, model.StateFailed,
				map[string]any{"code": "lease_expired"}); err != nil {
				return nil, err
			}
			if err := tx.Commit(); err != nil {
				return nil, err
			}
			return nil, nil
		}
		if _, err := tx.ExecContext(ctx, `UPDATE tasks SET state='queued',
			lease_owner=NULL, lease_token=NULL, lease_until=NULL,
			next_run_at=UTC_TIMESTAMP(6), updated_at=UTC_TIMESTAMP(6) WHERE id=?`, t.ID); err != nil {
			return nil, err
		}
		if err := insertEvent(ctx, tx, t.ID, t.Attempts, model.StateRunning, model.StateQueued,
			map[string]any{"reason": "lease_expired"}); err != nil {
			return nil, err
		}
		t.State = model.StateQueued
		t.LeaseOwner = nil
		t.LeaseToken = nil
		t.LeaseUntil = nil
	}
	token := randomHex(16)
	newAttempts := t.Attempts + 1
	res, err := tx.ExecContext(ctx, `UPDATE tasks SET state='running', attempts=?,
		lease_owner=?, lease_token=?, lease_until=TIMESTAMPADD(MICROSECOND, ?, UTC_TIMESTAMP(6)),
		updated_at=UTC_TIMESTAMP(6) WHERE id=? AND state='queued'`,
		newAttempts, workerID, token, lease.Microseconds(), t.ID)
	if err != nil {
		return nil, err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return nil, fmt.Errorf("claim race for task %s", t.ID)
	}
	if err := insertEvent(ctx, tx, t.ID, newAttempts, model.StateQueued, model.StateRunning,
		map[string]any{"worker": workerID, "reclaimed": reclaimed}); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	t.State = model.StateRunning
	t.Attempts = newAttempts
	t.LeaseOwner = &workerID
	t.LeaseToken = &token
	until := time.Now().UTC().Add(lease)
	t.LeaseUntil = &until
	t.Reclaimed = reclaimed
	return t, nil
}

func (s *Store) Heartbeat(ctx context.Context, id, token string, lease time.Duration) (bool, error) {
	res, err := s.db.ExecContext(ctx, `UPDATE tasks SET
		lease_until=TIMESTAMPADD(MICROSECOND, ?, UTC_TIMESTAMP(6)),
		updated_at=UTC_TIMESTAMP(6)
		WHERE id=? AND state='running' AND lease_token=?
		  AND lease_until > UTC_TIMESTAMP(6)`, lease.Microseconds(), id, token)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n == 1, nil
}

// CompleteTask commits the result only while the caller still owns a live lease.
func (s *Store) CompleteTask(ctx context.Context, t *model.Task, result []byte) error {
	if t.LeaseToken == nil {
		return ErrLeaseLost
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `UPDATE tasks SET state='succeeded', result=?,
		last_error='', lease_owner=NULL, lease_token=NULL, lease_until=NULL,
		updated_at=UTC_TIMESTAMP(6), finished_at=UTC_TIMESTAMP(6)
		WHERE id=? AND state='running' AND lease_token=?
		  AND lease_until > UTC_TIMESTAMP(6)`, string(result), t.ID, *t.LeaseToken)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return ErrLeaseLost
	}
	if err := insertEvent(ctx, tx, t.ID, t.Attempts, model.StateRunning, model.StateSucceeded, nil); err != nil {
		return err
	}
	return tx.Commit()
}

// RetryTask either requeues the task with a backoff or marks it failed.
// The returned terminal value is true when the task is now permanently failed.
func (s *Store) RetryTask(ctx context.Context, t *model.Task, code, message string, retryAfter time.Duration, retryable bool) (bool, error) {
	if t.LeaseToken == nil {
		return false, ErrLeaseLost
	}
	terminal := !retryable || t.Attempts >= t.MaxAttempts
	msg := truncateRunes(code+": "+message, 500)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if terminal {
		res, err := tx.ExecContext(ctx, `UPDATE tasks SET state='failed', last_error=?,
			lease_owner=NULL, lease_token=NULL, lease_until=NULL,
			updated_at=UTC_TIMESTAMP(6), finished_at=UTC_TIMESTAMP(6)
			WHERE id=? AND state='running' AND lease_token=?
			  AND lease_until > UTC_TIMESTAMP(6)`, msg, t.ID, *t.LeaseToken)
		if err != nil {
			return false, err
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return false, ErrLeaseLost
		}
		if err := insertEvent(ctx, tx, t.ID, t.Attempts, model.StateRunning, model.StateFailed,
			map[string]any{"code": code, "message": truncateRunes(message, 300)}); err != nil {
			return false, err
		}
	} else {
		next := time.Now().UTC().Add(retryAfter)
		res, err := tx.ExecContext(ctx, `UPDATE tasks SET state='queued', next_run_at=?,
			last_error=?, lease_owner=NULL, lease_token=NULL, lease_until=NULL,
			updated_at=UTC_TIMESTAMP(6)
			WHERE id=? AND state='running' AND lease_token=?
			  AND lease_until > UTC_TIMESTAMP(6)`, next, msg, t.ID, *t.LeaseToken)
		if err != nil {
			return false, err
		}
		if n, _ := res.RowsAffected(); n != 1 {
			return false, ErrLeaseLost
		}
		if err := insertEvent(ctx, tx, t.ID, t.Attempts, model.StateRunning, model.StateQueued,
			map[string]any{"code": code, "message": truncateRunes(message, 300),
				"next_run_at": next, "retry_after_ms": retryAfter.Milliseconds()}); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return terminal, nil
}

// ReleaseTask returns a claimed task to the queue without spending another
// attempt. Used for graceful worker shutdown.
func (s *Store) ReleaseTask(ctx context.Context, t *model.Task, reason string) error {
	if t.LeaseToken == nil {
		return ErrLeaseLost
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `UPDATE tasks SET state='queued',
		next_run_at=UTC_TIMESTAMP(6), lease_owner=NULL, lease_token=NULL, lease_until=NULL,
		updated_at=UTC_TIMESTAMP(6) WHERE id=? AND state='running' AND lease_token=?
		  AND lease_until > UTC_TIMESTAMP(6)`, t.ID, *t.LeaseToken)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return ErrLeaseLost
	}
	if err := insertEvent(ctx, tx, t.ID, t.Attempts, model.StateRunning, model.StateQueued,
		map[string]any{"reason": reason}); err != nil {
		return err
	}
	return tx.Commit()
}

func truncateRunes(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n])
}
