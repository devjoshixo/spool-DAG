package spool

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

var (
	// ErrWorkflowExists indicates a workflow template with the same ID is already persisted.
	ErrWorkflowExists = errors.New("workflow already exists")
	// ErrWorkflowNotFound indicates no persisted workflow template matches the given ID.
	ErrWorkflowNotFound = errors.New("workflow not found")
	// ErrRunNotFound indicates no persisted workflow run matches the given RunID.
	ErrRunNotFound = errors.New("run not found")
	// ErrStepNotFound indicates no persisted step matches the given RunID and StepID.
	ErrStepNotFound = errors.New("step not found")
	// ErrStaleLease indicates a worker attempted to update a step with an outdated owner or fencing token.
	ErrStaleLease = errors.New("stale lease or fencing token")
	// ErrRunNotRunning indicates the parent workflow run is no longer in the running state.
	ErrRunNotRunning = errors.New("run is not running")
)

// WorkflowTemplate holds a validated workflow definition and its precomputed forward edges.
type WorkflowTemplate struct {
	ID         string
	Workflow   Workflow
	Dependents map[string][]string
	CreatedAt  time.Time
}

// StepRecord holds the persisted execution and lease state of a single step in a run.
type StepRecord struct {
	RunID          string
	StepID         string
	Handler        string
	Status         StepStatus
	PendingDeps    int
	DependsOn      []string
	Dependents     []string
	Input          json.RawMessage
	Output         json.RawMessage
	ErrMsg         string
	Attempt        int
	MaxAttempts    int
	NextRetryAt    time.Time
	LeaseOwner     string
	LeaseExpiresAt time.Time
	FenceToken     int64
	StartedAt      time.Time
	FinishedAt     time.Time
}

// RunRecord represents a single execution instance of a workflow template.
type RunRecord struct {
	RunID       string
	WorkflowID  string
	Status      WorkflowStatus
	DrainOnFail bool
	Input       json.RawMessage
	ErrMsg      string
	CreatedAt   time.Time
	CompletedAt time.Time
	Steps       map[string]StepRecord
}

// ClaimedStep carries everything a stateless worker needs to execute a claimed step.
type ClaimedStep struct {
	RunID       string
	WorkflowID  string
	StepID      string
	Handler     string
	Input       json.RawMessage
	Attempt     int
	MaxAttempts int
	FenceToken  int64
	DrainOnFail bool
	Retry       RetryPolicy
}

// DLQEntry records a step that exhausted retries or failed non-retryably.
type DLQEntry struct {
	ID        int64
	RunID     string
	StepID    string
	Handler   string
	Input     json.RawMessage
	LastError string
	Attempts  int
	FailedAt  time.Time
}

// Store persists workflow templates, runs, step leases/fencing tokens, and dead-letter queue entries.
type Store interface {
	CreateWorkflow(ctx context.Context, tpl WorkflowTemplate) error
	GetWorkflow(ctx context.Context, workflowID string) (*WorkflowTemplate, error)
	CreateRun(ctx context.Context, run RunRecord, steps []StepRecord) error
	GetRun(ctx context.Context, runID string) (*RunRecord, error)
	ListRuns(ctx context.Context, workflowID string) ([]RunRecord, error)
	ClaimStep(ctx context.Context, workerID string, leaseTTL time.Duration, now time.Time) (*ClaimedStep, error)
	Heartbeat(ctx context.Context, runID, stepID, workerID string, fenceToken int64, leaseTTL time.Duration, now time.Time) error
	CompleteStep(ctx context.Context, runID, stepID, workerID string, fenceToken int64, output json.RawMessage, now time.Time) error
	FailStep(ctx context.Context, runID, stepID, workerID string, fenceToken int64, errMsg string, retryAt *time.Time, permanent bool, now time.Time) error
	ReapExpiredLeases(ctx context.Context, now time.Time) (int, error)
	ListDLQ(ctx context.Context) ([]DLQEntry, error)
	Close() error
}
