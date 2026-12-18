package spool

import (
	"context"
	"encoding/json"
	"time"
)

// Handler executes a single workflow step with its JSON payload.
type Handler func(ctx context.Context, input json.RawMessage) (json.RawMessage, error)

// RetryPolicy configures automatic step retries on transient errors.
type RetryPolicy struct {
	MaxAttempts int           `json:"max_attempts,omitempty"`
	BaseBackoff time.Duration `json:"base_backoff,omitempty"`
	MaxBackoff  time.Duration `json:"max_backoff,omitempty"`
}

// Step defines one unit of work and its upstream dependencies.
type Step struct {
	ID        string          `json:"id"`
	Handler   string          `json:"handler"`
	DependsOn []string        `json:"depends_on,omitempty"`
	Input     json.RawMessage `json:"input,omitempty"`
	Retry     RetryPolicy     `json:"retry,omitempty"`
}

// Workflow defines a DAG of steps to execute.
type Workflow struct {
	ID          string      `json:"id"`
	Steps       []Step      `json:"steps"`
	DrainOnFail bool        `json:"drain_on_fail,omitempty"`
	Retry       RetryPolicy `json:"retry,omitempty"`
}

// Plan holds a validated DAG and precomputed scheduling metadata.
type Plan struct {
	WorkflowID  string
	Steps       map[string]Step
	InDegree    map[string]int
	Dependents  map[string][]string
	Order       []string
	DrainOnFail bool
}

// StepStatus represents the lifecycle state of a single step.
type StepStatus string

const (
	StepStatusNotStarted StepStatus = "not_started"
	StepStatusRunning    StepStatus = "running"
	StepStatusCompleted  StepStatus = "completed"
	StepStatusFailed     StepStatus = "failed"
	StepStatusCancelled  StepStatus = "cancelled"
)

// WorkflowStatus represents the terminal state of a workflow run.
type WorkflowStatus string

const (
	WorkflowStatusRunning   WorkflowStatus = "running"
	WorkflowStatusCompleted WorkflowStatus = "completed"
	WorkflowStatusFailed    WorkflowStatus = "failed"
	WorkflowStatusCancelled WorkflowStatus = "cancelled"
)

// StepResult records execution details for one step in a workflow run.
type StepResult struct {
	StepID     string
	Status     StepStatus
	Attempt    int
	Input      json.RawMessage
	Output     json.RawMessage
	Err        error
	StartedAt  time.Time
	FinishedAt time.Time
	Duration   time.Duration
}

// RunResult records the overall outcome and per-step breakdown of a workflow run.
type RunResult struct {
	WorkflowID string
	Status     WorkflowStatus
	Steps      map[string]StepResult
	StartedAt  time.Time
	FinishedAt time.Time
	Duration   time.Duration
}
