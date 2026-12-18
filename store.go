package spool

import (
	"context"
	"encoding/json"
	"errors"
	"time"
)

var (
	// ErrWorkflowExists indicates a workflow with the same ID is already persisted.
	ErrWorkflowExists = errors.New("workflow already exists")
	// ErrWorkflowNotFound indicates no persisted workflow matches the given ID.
	ErrWorkflowNotFound = errors.New("workflow not found")
)

// StepRecord holds the persisted execution state of a single step.
type StepRecord struct {
	StepID     string
	Handler    string
	Status     StepStatus
	Attempt    int
	Input      json.RawMessage
	Output     json.RawMessage
	ErrMsg     string
	StartedAt  time.Time
	FinishedAt time.Time
}

// StoredWorkflow represents a workflow and all of its step records loaded from Store.
type StoredWorkflow struct {
	Workflow   Workflow
	Status     WorkflowStatus
	StartedAt  time.Time
	FinishedAt time.Time
	Steps      map[string]StepRecord
}

// DLQEntry records a step that exhausted retries or failed non-retryably.
type DLQEntry struct {
	ID         int64
	WorkflowID string
	StepID     string
	Handler    string
	Input      json.RawMessage
	LastError  string
	Attempts   int
	FailedAt   time.Time
}

// Store persists workflow state, step transitions, and dead-letter queue entries.
type Store interface {
	CreateWorkflow(ctx context.Context, wf Workflow, steps []StepRecord, startedAt time.Time) error
	UpdateStep(ctx context.Context, workflowID string, step StepRecord) error
	CompleteWorkflow(ctx context.Context, workflowID string, status WorkflowStatus, finishedAt time.Time) error
	PushDLQ(ctx context.Context, entry DLQEntry) error
	ListDLQ(ctx context.Context) ([]DLQEntry, error)
	LoadWorkflow(ctx context.Context, workflowID string) (*StoredWorkflow, error)
	ListRunningWorkflows(ctx context.Context) ([]string, error)
	Close() error
}
