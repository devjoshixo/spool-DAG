package spool

import (
	"bytes"
	"context"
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
	// ErrNoStore indicates Resume was called without a configured Store.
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

// NonRetryable wraps err so the engine skips retries and moves straight to failure/DLQ.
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

// WithStore attaches a durable Store for persistence, DLQ, and crash recovery.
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

// Engine validates and executes workflow DAGs.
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

// Register binds a named handler function for use by workflows.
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
		return fmt.Errorf("handler %q already registered: %w", name, ErrInvalidHandler)
	}
	e.handlers[name] = fn
	return nil
}

// Run validates wf, persists initial state if a Store is configured, and executes ready steps concurrently.
func (e *Engine) Run(ctx context.Context, wf Workflow) (RunResult, error) {
	e.mu.RLock()
	handlers := maps.Clone(e.handlers)
	e.mu.RUnlock()

	plan, err := Validate(wf, handlers)
	if err != nil {
		return RunResult{}, err
	}

	runStart := time.Now()
	results := make(map[string]StepResult, len(plan.Steps))
	records := make([]StepRecord, 0, len(plan.Order))
	for _, id := range plan.Order {
		step := plan.Steps[id]
		results[id] = StepResult{
			StepID: id,
			Status: StepStatusNotStarted,
			Input:  bytes.Clone(step.Input),
		}
		records = append(records, StepRecord{
			StepID:  id,
			Handler: step.Handler,
			Status:  StepStatusNotStarted,
			Input:   bytes.Clone(step.Input),
		})
	}

	if e.store != nil {
		if err := e.store.CreateWorkflow(context.WithoutCancel(ctx), wf, records, runStart); err != nil {
			return RunResult{}, err
		}
	}

	remaining := maps.Clone(plan.InDegree)
	return e.executePlan(ctx, wf, plan, handlers, results, remaining, nil, false, runStart)
}

// Resume reloads an interrupted workflow from Store and completes any unfinished steps.
func (e *Engine) Resume(ctx context.Context, workflowID string) (RunResult, error) {
	if e.store == nil {
		return RunResult{}, ErrNoStore
	}

	stored, err := e.store.LoadWorkflow(ctx, workflowID)
	if err != nil {
		return RunResult{}, err
	}

	if stored.Status != WorkflowStatusRunning {
		return storedToRunResult(stored), nil
	}

	e.mu.RLock()
	handlers := maps.Clone(e.handlers)
	e.mu.RUnlock()

	plan, err := Validate(stored.Workflow, handlers)
	if err != nil {
		return RunResult{}, err
	}

	results := make(map[string]StepResult, len(plan.Steps))
	remaining := maps.Clone(plan.InDegree)
	var preErrs []error
	preFailed := false

	for id, step := range plan.Steps {
		rec, ok := stored.Steps[id]
		if !ok {
			results[id] = StepResult{
				StepID: id,
				Status: StepStatusNotStarted,
				Input:  bytes.Clone(step.Input),
			}
			continue
		}

		res := StepResult{
			StepID:     id,
			Status:     rec.Status,
			Attempt:    rec.Attempt,
			Input:      bytes.Clone(step.Input),
			Output:     bytes.Clone(rec.Output),
			StartedAt:  rec.StartedAt,
			FinishedAt: rec.FinishedAt,
		}
		if !rec.StartedAt.IsZero() && !rec.FinishedAt.IsZero() {
			res.Duration = rec.FinishedAt.Sub(rec.StartedAt)
		}
		if rec.ErrMsg != "" {
			res.Err = errors.New(rec.ErrMsg)
		}

		switch rec.Status {
		case StepStatusCompleted:
			for _, childID := range plan.Dependents[id] {
				remaining[childID]--
			}
		case StepStatusRunning:
			policy := resolveRetry(step, stored.Workflow, e.defaultRetry)
			if rec.Attempt >= policy.MaxAttempts {
				now := time.Now()
				crashErr := fmt.Errorf("interrupted at max attempts (%d)", policy.MaxAttempts)
				res.Status = StepStatusFailed
				res.Err = crashErr
				res.FinishedAt = now
				if !res.StartedAt.IsZero() {
					res.Duration = now.Sub(res.StartedAt)
				}
				rec.Status = StepStatusFailed
				rec.ErrMsg = crashErr.Error()
				rec.FinishedAt = now
				_ = e.store.UpdateStep(context.WithoutCancel(ctx), plan.WorkflowID, rec)
				_ = e.store.PushDLQ(context.WithoutCancel(ctx), DLQEntry{
					WorkflowID: plan.WorkflowID,
					StepID:     id,
					Handler:    step.Handler,
					Input:      bytes.Clone(step.Input),
					LastError:  crashErr.Error(),
					Attempts:   rec.Attempt,
					FailedAt:   now,
				})
				preErrs = append(preErrs, fmt.Errorf("step %q: %w", id, crashErr))
				preFailed = true
			} else {
				res.Status = StepStatusNotStarted
			}
		case StepStatusFailed:
			preErrs = append(preErrs, fmt.Errorf("step %q: %s", id, rec.ErrMsg))
			preFailed = true
		}

		results[id] = res
	}

	return e.executePlan(ctx, stored.Workflow, plan, handlers, results, remaining, preErrs, preFailed, stored.StartedAt)
}

// ResumeAll resumes all workflows currently marked running in Store concurrently.
func (e *Engine) ResumeAll(ctx context.Context) ([]RunResult, error) {
	if e.store == nil {
		return nil, ErrNoStore
	}

	ids, err := e.store.ListRunningWorkflows(ctx)
	if err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return nil, nil
	}

	results := make([]RunResult, len(ids))
	errs := make([]error, len(ids))
	var wg sync.WaitGroup

	for i, id := range ids {
		wg.Add(1)
		go func(idx int, wfID string) {
			defer wg.Done()
			results[idx], errs[idx] = e.Resume(ctx, wfID)
		}(i, id)
	}
	wg.Wait()

	return results, errors.Join(errs...)
}

func (e *Engine) executePlan(
	ctx context.Context,
	wf Workflow,
	plan *Plan,
	handlers map[string]Handler,
	results map[string]StepResult,
	remaining map[string]int,
	preErrs []error,
	preFailed bool,
	runStart time.Time,
) (RunResult, error) {
	if err := ctx.Err(); err != nil {
		runEnd := time.Now()
		if e.store != nil {
			_ = e.store.CompleteWorkflow(context.WithoutCancel(ctx), plan.WorkflowID, WorkflowStatusCancelled, runEnd)
		}
		return RunResult{
			WorkflowID: plan.WorkflowID,
			Status:     WorkflowStatusCancelled,
			Steps:      results,
			StartedAt:  runStart,
			FinishedAt: runEnd,
			Duration:   runEnd.Sub(runStart),
		}, err
	}

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	var (
		mu     sync.Mutex
		errs   = append([]error(nil), preErrs...)
		failed = preFailed
		active int
		doneCh = make(chan struct{})
	)

	var launch func(stepID string)
	launch = func(stepID string) {
		step := plan.Steps[stepID]
		fn := handlers[step.Handler]
		policy := resolveRetry(step, wf, e.defaultRetry)
		stepStart := time.Now()

		res := results[stepID]
		prevAttempt := res.Attempt
		res.Status = StepStatusRunning
		res.StartedAt = stepStart
		results[stepID] = res
		active++

		go func() {
			out, stepErr, finalAttempt := e.runWithRetries(runCtx, plan.WorkflowID, step, fn, policy, prevAttempt, stepStart)
			finish := time.Now()

			mu.Lock()
			defer mu.Unlock()

			var finalStatus StepStatus
			switch {
			case stepErr == nil:
				finalStatus = StepStatusCompleted
			case ctx.Err() != nil || (failed && !plan.DrainOnFail && errors.Is(stepErr, context.Canceled)):
				finalStatus = StepStatusCancelled
			default:
				finalStatus = StepStatusFailed
			}

			if e.store != nil {
				persistCtx := context.WithoutCancel(ctx)
				errMsg := ""
				if stepErr != nil {
					errMsg = stepErr.Error()
				}
				if err := e.store.UpdateStep(persistCtx, plan.WorkflowID, StepRecord{
					StepID:     stepID,
					Handler:    step.Handler,
					Status:     finalStatus,
					Attempt:    finalAttempt,
					Input:      bytes.Clone(step.Input),
					Output:     bytes.Clone(out),
					ErrMsg:     errMsg,
					StartedAt:  stepStart,
					FinishedAt: finish,
				}); err != nil && stepErr == nil {
					stepErr = err
					finalStatus = StepStatusFailed
					errMsg = err.Error()
				}
				if finalStatus == StepStatusFailed {
					_ = e.store.PushDLQ(persistCtx, DLQEntry{
						WorkflowID: plan.WorkflowID,
						StepID:     stepID,
						Handler:    step.Handler,
						Input:      bytes.Clone(step.Input),
						LastError:  errMsg,
						Attempts:   finalAttempt,
						FailedAt:   finish,
					})
				}
			}

			res := results[stepID]
			res.Status = finalStatus
			res.Attempt = finalAttempt
			res.FinishedAt = finish
			res.Duration = finish.Sub(stepStart)
			res.Output = out
			res.Err = stepErr
			results[stepID] = res

			if stepErr != nil {
				errs = append(errs, fmt.Errorf("step %q: %w", stepID, stepErr))
				failed = true
				if !plan.DrainOnFail {
					cancelRun()
				}
			} else if !failed && runCtx.Err() == nil {
				for _, childID := range plan.Dependents[stepID] {
					remaining[childID]--
					if remaining[childID] == 0 {
						launch(childID)
					}
				}
			}

			active--
			if active == 0 {
				close(doneCh)
			}
		}()
	}

	mu.Lock()
	if !failed {
		for _, id := range plan.Order {
			if results[id].Status == StepStatusNotStarted && remaining[id] == 0 {
				launch(id)
			}
		}
	}
	if active == 0 {
		close(doneCh)
	}
	mu.Unlock()

	<-doneCh

	runEnd := time.Now()
	wfStatus := WorkflowStatusCompleted
	if ctx.Err() != nil {
		wfStatus = WorkflowStatusCancelled
		if len(errs) == 0 {
			errs = append(errs, ctx.Err())
		}
	} else if failed {
		wfStatus = WorkflowStatusFailed
	}

	if e.store != nil {
		if err := e.store.CompleteWorkflow(context.WithoutCancel(ctx), plan.WorkflowID, wfStatus, runEnd); err != nil {
			errs = append(errs, err)
		}
	}

	return RunResult{
		WorkflowID: plan.WorkflowID,
		Status:     wfStatus,
		Steps:      results,
		StartedAt:  runStart,
		FinishedAt: runEnd,
		Duration:   runEnd.Sub(runStart),
	}, errors.Join(errs...)
}

func (e *Engine) runWithRetries(
	ctx context.Context,
	workflowID string,
	step Step,
	fn Handler,
	policy RetryPolicy,
	prevAttempt int,
	stepStart time.Time,
) (json.RawMessage, error, int) {
	var (
		out     json.RawMessage
		stepErr error
		attempt = prevAttempt
	)

	for attempt < policy.MaxAttempts {
		attempt++
		if e.store != nil {
			_ = e.store.UpdateStep(context.WithoutCancel(ctx), workflowID, StepRecord{
				StepID:    step.ID,
				Handler:   step.Handler,
				Status:    StepStatusRunning,
				Attempt:   attempt,
				Input:     bytes.Clone(step.Input),
				StartedAt: stepStart,
			})
		}

		out, stepErr = invokeSafely(ctx, step.ID, fn, bytes.Clone(step.Input))
		if stepErr == nil {
			return out, nil, attempt
		}
		if IsNonRetryable(stepErr) || errors.Is(stepErr, ErrStepPanicked) || ctx.Err() != nil {
			return out, stepErr, attempt
		}
		if attempt >= policy.MaxAttempts {
			return out, stepErr, attempt
		}

		delay := retryDelay(attempt, policy)
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err(), attempt
		}
	}

	return out, stepErr, attempt
}

func invokeSafely(ctx context.Context, stepID string, fn Handler, input json.RawMessage) (out json.RawMessage, err error) {
	defer func() {
		if r := recover(); r != nil {
			out = nil
			err = fmt.Errorf("step %q panicked (%v): %w", stepID, r, ErrStepPanicked)
		}
	}()
	return fn(ctx, input)
}

func resolveRetry(step Step, wf Workflow, def RetryPolicy) RetryPolicy {
	p := def
	if wf.Retry.MaxAttempts > 0 {
		p.MaxAttempts = wf.Retry.MaxAttempts
	}
	if wf.Retry.BaseBackoff > 0 {
		p.BaseBackoff = wf.Retry.BaseBackoff
	}
	if wf.Retry.MaxBackoff > 0 {
		p.MaxBackoff = wf.Retry.MaxBackoff
	}
	if step.Retry.MaxAttempts > 0 {
		p.MaxAttempts = step.Retry.MaxAttempts
	}
	if step.Retry.BaseBackoff > 0 {
		p.BaseBackoff = step.Retry.BaseBackoff
	}
	if step.Retry.MaxBackoff > 0 {
		p.MaxBackoff = step.Retry.MaxBackoff
	}
	return p
}

func retryDelay(attempt int, p RetryPolicy) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	shift := min(attempt-1, 30)
	backoff := p.BaseBackoff
	for range shift {
		if backoff > p.MaxBackoff/2 {
			backoff = p.MaxBackoff
			break
		}
		backoff *= 2
	}
	if backoff > p.MaxBackoff {
		backoff = p.MaxBackoff
	}
	half := backoff / 2
	if half <= 0 {
		return backoff
	}
	return half + time.Duration(rand.Int64N(int64(half)+1))
}

func storedToRunResult(stored *StoredWorkflow) RunResult {
	steps := make(map[string]StepResult, len(stored.Steps))
	for id, rec := range stored.Steps {
		sr := StepResult{
			StepID:     id,
			Status:     rec.Status,
			Attempt:    rec.Attempt,
			Input:      bytes.Clone(rec.Input),
			Output:     bytes.Clone(rec.Output),
			StartedAt:  rec.StartedAt,
			FinishedAt: rec.FinishedAt,
		}
		if !rec.StartedAt.IsZero() && !rec.FinishedAt.IsZero() {
			sr.Duration = rec.FinishedAt.Sub(rec.StartedAt)
		}
		if rec.ErrMsg != "" {
			sr.Err = errors.New(rec.ErrMsg)
		}
		steps[id] = sr
	}

	var dur time.Duration
	if !stored.StartedAt.IsZero() && !stored.FinishedAt.IsZero() {
		dur = stored.FinishedAt.Sub(stored.StartedAt)
	}
	return RunResult{
		WorkflowID: stored.Workflow.ID,
		Status:     stored.Status,
		Steps:      steps,
		StartedAt:  stored.StartedAt,
		FinishedAt: stored.FinishedAt,
		Duration:   dur,
	}
}
