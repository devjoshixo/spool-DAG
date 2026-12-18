package spool

import (
	"bytes"
	"context"
	cryptorand "crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"sync"
	"time"
)

var (
	// ErrInvalidHandler indicates an invalid or duplicate handler registration.
	ErrInvalidHandler = errors.New("invalid handler")
	// ErrStepPanicked indicates a step handler panicked during execution.
	ErrStepPanicked = errors.New("step panicked")
	// ErrNonRetryable marks an error as permanent so retries are skipped immediately.
	ErrNonRetryable = errors.New("non-retryable error")
	// ErrNoStore indicates an operation requiring persistence was called without a Store.
	ErrNoStore = errors.New("no store configured")
)

type nonRetryableError struct {
	err error
}

func (e nonRetryableError) Error() string { return e.err.Error() }
func (e nonRetryableError) Unwrap() error { return e.err }
func (e nonRetryableError) Is(target error) bool {
	return target == ErrNonRetryable
}

// NonRetryable wraps err so workers skip retries and move straight to failure/DLQ.
func NonRetryable(err error) error {
	if err == nil {
		return nil
	}
	return nonRetryableError{err: err}
}

// IsNonRetryable reports whether err is marked non-retryable.
func IsNonRetryable(err error) bool {
	return errors.Is(err, ErrNonRetryable)
}

// EngineOption configures an Engine.
type EngineOption func(*Engine)

// WithStore attaches a durable Store for workflow templates, runs, leases, and DLQ.
func WithStore(store Store) EngineOption {
	return func(e *Engine) {
		e.store = store
	}
}

// WithDefaultRetry sets the default RetryPolicy for workflows and steps.
func WithDefaultRetry(policy RetryPolicy) EngineOption {
	return func(e *Engine) {
		if policy.MaxAttempts > 0 {
			e.defaultRetry.MaxAttempts = policy.MaxAttempts
		}
		if policy.BaseBackoff > 0 {
			e.defaultRetry.BaseBackoff = policy.BaseBackoff
		}
		if policy.MaxBackoff > 0 {
			e.defaultRetry.MaxBackoff = policy.MaxBackoff
		}
	}
}

// Engine validates, submits, and triggers workflow DAGs and holds registered step handlers.
type Engine struct {
	mu           sync.RWMutex
	handlers     map[string]Handler
	store        Store
	defaultRetry RetryPolicy
}

// NewEngine creates an Engine with an empty handler registry and default retry policy.
func NewEngine(opts ...EngineOption) *Engine {
	e := &Engine{
		handlers: make(map[string]Handler),
		defaultRetry: RetryPolicy{
			MaxAttempts: 3,
			BaseBackoff: 100 * time.Millisecond,
			MaxBackoff:  5 * time.Second,
		},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(e)
		}
	}
	return e
}

// Register binds a named handler function to the engine.
func (e *Engine) Register(name string, fn Handler) error {
	if name == "" {
		return fmt.Errorf("handler name is empty: %w", ErrInvalidHandler)
	}
	if fn == nil {
		return fmt.Errorf("handler %q is nil: %w", name, ErrInvalidHandler)
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	if _, exists := e.handlers[name]; exists {
		return fmt.Errorf("duplicate handler %q: %w", name, ErrInvalidHandler)
	}
	e.handlers[name] = fn
	return nil
}

// Submit validates wf, assigns a server-generated UUID WorkflowID, persists the template, and returns the WorkflowID.
func (e *Engine) Submit(ctx context.Context, wf Workflow) (string, error) {
	if e.store == nil {
		return "", ErrNoStore
	}

	wf.ID = newUUID()

	e.mu.RLock()
	handlers := maps.Clone(e.handlers)
	e.mu.RUnlock()

	plan, err := Validate(wf, handlers)
	if err != nil {
		return "", err
	}

	tpl := WorkflowTemplate{
		ID:         wf.ID,
		Workflow:   wf,
		Dependents: plan.Dependents,
		CreatedAt:  time.Now().UTC(),
	}
	if err := e.store.CreateWorkflow(ctx, tpl); err != nil {
		return "", err
	}
	return wf.ID, nil
}

// Trigger creates a new execution RunID for workflowID with optional per-run input and returns the RunID.
func (e *Engine) Trigger(ctx context.Context, workflowID string, input json.RawMessage) (string, error) {
	if e.store == nil {
		return "", ErrNoStore
	}

	tpl, err := e.store.GetWorkflow(ctx, workflowID)
	if err != nil {
		return "", err
	}

	now := time.Now().UTC()
	runID := newUUID()

	steps := make([]StepRecord, 0, len(tpl.Workflow.Steps))
	for _, st := range tpl.Workflow.Steps {
		policy := e.resolveRetryPolicy(st.Retry, tpl.Workflow.Retry)
		steps = append(steps, StepRecord{
			RunID:       runID,
			StepID:      st.ID,
			Handler:     st.Handler,
			Status:      StepStatusNotStarted,
			PendingDeps: len(st.DependsOn),
			DependsOn:   append([]string(nil), st.DependsOn...),
			Dependents:  append([]string(nil), tpl.Dependents[st.ID]...),
			Input:       bytes.Clone(st.Input),
			MaxAttempts: policy.MaxAttempts,
		})
	}

	run := RunRecord{
		RunID:       runID,
		WorkflowID:  workflowID,
		Status:      WorkflowStatusRunning,
		DrainOnFail: tpl.Workflow.DrainOnFail,
		Input:       bytes.Clone(input),
		CreatedAt:   now,
	}
	if err := e.store.CreateRun(ctx, run, steps); err != nil {
		return "", err
	}
	return runID, nil
}

// GetRun returns the current state and per-step breakdown for runID.
func (e *Engine) GetRun(ctx context.Context, runID string) (*RunRecord, error) {
	if e.store == nil {
		return nil, ErrNoStore
	}
	return e.store.GetRun(ctx, runID)
}

// ListRuns returns run history for workflowID, newest first.
func (e *Engine) ListRuns(ctx context.Context, workflowID string) ([]RunRecord, error) {
	if e.store == nil {
		return nil, ErrNoStore
	}
	return e.store.ListRuns(ctx, workflowID)
}

func (e *Engine) handlerFor(name string) (Handler, bool) {
	e.mu.RLock()
	fn, ok := e.handlers[name]
	e.mu.RUnlock()
	return fn, ok
}

func (e *Engine) resolveRetryPolicy(stepPolicy, wfPolicy RetryPolicy) RetryPolicy {
	out := e.defaultRetry
	for _, p := range []RetryPolicy{wfPolicy, stepPolicy} {
		if p.MaxAttempts > 0 {
			out.MaxAttempts = p.MaxAttempts
		}
		if p.BaseBackoff > 0 {
			out.BaseBackoff = p.BaseBackoff
		}
		if p.MaxBackoff > 0 {
			out.MaxBackoff = p.MaxBackoff
		}
	}
	if out.MaxAttempts <= 0 {
		out.MaxAttempts = 1
	}
	return out
}

func computeRetryDelay(attempt int, policy RetryPolicy) time.Duration {
	if policy.BaseBackoff <= 0 {
		return 0
	}
	backoff := policy.BaseBackoff
	for i := 1; i < attempt; i++ {
		if policy.MaxBackoff > 0 && backoff >= policy.MaxBackoff/2 {
			backoff = policy.MaxBackoff
			break
		}
		backoff *= 2
	}
	if policy.MaxBackoff > 0 && backoff > policy.MaxBackoff {
		backoff = policy.MaxBackoff
	}
	// Equal Jitter: half deterministic backoff + half uniform random avoids retry thundering herds.
	half := backoff / 2
	if half <= 0 {
		return backoff
	}
	return half + time.Duration(rand.Int64N(int64(half)+1))
}

func invokeSafely(ctx context.Context, fn Handler, input json.RawMessage) (out json.RawMessage, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%w: %v", ErrStepPanicked, r)
		}
	}()
	return fn(ctx, input)
}

func newUUID() string {
	var b [16]byte
	_, _ = cryptorand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
