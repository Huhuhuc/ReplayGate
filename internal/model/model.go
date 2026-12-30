package model

import (
	"encoding/json"
	"time"
)

const (
	StateQueued    = "queued"
	StateRunning   = "running"
	StateSucceeded = "succeeded"
	StateFailed    = "failed"
)

// Task is the persisted task record. Internal lease fields are hidden from the
// public JSON representation; they are used only by the worker.
type Task struct {
	ID             string          `json:"id"`
	TenantID       string          `json:"-"`
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	State          string          `json:"state"`
	Attempts       int             `json:"attempts"`
	MaxAttempts    int             `json:"max_attempts"`
	NextRunAt      time.Time       `json:"next_run_at"`
	LeaseOwner     *string         `json:"-"`
	LeaseToken     *string         `json:"-"`
	LeaseUntil     *time.Time      `json:"-"`
	Result         json.RawMessage `json:"result,omitempty"`
	LastError      string          `json:"last_error,omitempty"`
	IdempotencyKey string          `json:"-"`
	RequestHash    string          `json:"-"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
	FinishedAt     *time.Time      `json:"finished_at,omitempty"`
	Reclaimed      bool            `json:"-"`
}

type TaskEvent struct {
	ID        int64           `json:"id"`
	TaskID    string          `json:"task_id"`
	Attempt   int             `json:"attempt"`
	FromState *string         `json:"from_state,omitempty"`
	ToState   string          `json:"to_state"`
	Detail    json.RawMessage `json:"detail,omitempty"`
	CreatedAt time.Time       `json:"created_at"`
}
