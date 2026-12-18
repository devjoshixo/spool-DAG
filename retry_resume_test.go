package spool_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"spool"
)

func TestEngine_RetriesTransientAndSucceeds(t *testing.T) {
	t.Parallel()

	st, _ := openTestSQLite(t)
	eng := spool.NewEngine(
		spool.WithStore(st),
		spool.WithDefaultRetry(spool.RetryPolicy{
			MaxAttempts: 3,
			BaseBackoff: 10 * time.Millisecond,
			MaxBackoff:  50 * time.Millisecond,
		}),
	)

	var calls atomic.Int32
	mustRegister(t, eng, "flaky", func(_ context.Context, _ json.RawMessage) (json.RawMessage, error) {
		n := calls.Add(1)
		if n < 3 {
			return nil, errors.New("503 upstream timeout")
		}
		return json.RawMessage(`{"ok":true}`), nil
	})

	res, err := eng.Run(context.Background(), spool.Workflow{
		ID:    "wf-retry-ok",
		Steps: []spool.Step{{ID: "s1", Handler: "flaky"}},
	})
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if calls.Load() != 3 || res.Steps["s1"].Attempt != 3 || res.Status != spool.WorkflowStatusCompleted {
		t.Fatalf("unexpected retry outcome: calls=%d step=%+v status=%q", calls.Load(), res.Steps["s1"], res.Status)
	}

	dlq, err := st.ListDLQ(context.Background())
	if err != nil {
		t.Fatalf("ListDLQ() error = %v", err)
	}
	if len(dlq) != 0 {
		t.Fatalf("expected empty DLQ, got %+v", dlq)
	}
}

func TestEngine_NonRetryableSkipsRetriesAndPushesDLQ(t *testing.T) {
	t.Parallel()

	st, _ := openTestSQLite(t)
	eng := spool.NewEngine(
		spool.WithStore(st),
		spool.WithDefaultRetry(spool.RetryPolicy{
			MaxAttempts: 3,
			BaseBackoff: 5 * time.Millisecond,
			MaxBackoff:  20 * time.Millisecond,
		}),
	)

	errLowBalance := errors.New("insufficient balance")
	var calls atomic.Int32
	mustRegister(t, eng, "charge", func(_ context.Context, _ json.RawMessage) (json.RawMessage, error) {
		calls.Add(1)
		return nil, spool.NonRetryable(errLowBalance)
	})
	mustRegister(t, eng, "ship", noopHandler)

	res, err := eng.Run(context.Background(), spool.Workflow{
		ID: "wf-nonretry",
		Steps: []spool.Step{
			{ID: "charge", Handler: "charge", Input: json.RawMessage(`{"amt":999}`)},
			{ID: "ship", Handler: "ship", DependsOn: []string{"charge"}},
		},
	})
	if !errors.Is(err, errLowBalance) || !spool.IsNonRetryable(err) {
		t.Fatalf("Run() error = %v, want non-retryable %v", err, errLowBalance)
	}
	if calls.Load() != 1 {
		t.Fatalf("expected 1 attempt on non-retryable error, got %d", calls.Load())
	}
	if res.Steps["ship"].Status != spool.StepStatusNotStarted {
		t.Fatalf("ship.Status = %q, want not_started", res.Steps["ship"].Status)
	}

	dlq, err := st.ListDLQ(context.Background())
	if err != nil {
		t.Fatalf("ListDLQ() error = %v", err)
	}
	if len(dlq) != 1 || dlq[0].StepID != "charge" || dlq[0].Attempts != 1 {
		t.Fatalf("unexpected DLQ: %+v", dlq)
	}
}

func TestEngine_ExhaustedRetriesPushDLQ(t *testing.T) {
	t.Parallel()

	st, _ := openTestSQLite(t)
	eng := spool.NewEngine(
		spool.WithStore(st),
		spool.WithDefaultRetry(spool.RetryPolicy{
			MaxAttempts: 3,
			BaseBackoff: 5 * time.Millisecond,
			MaxBackoff:  10 * time.Millisecond,
		}),
	)

	var calls atomic.Int32
	mustRegister(t, eng, "always_fail", func(_ context.Context, _ json.RawMessage) (json.RawMessage, error) {
		calls.Add(1)
		return nil, errors.New("connection refused")
	})

	res, err := eng.Run(context.Background(), spool.Workflow{
		ID: "wf-dlq",
		Steps: []spool.Step{{
			ID:      "s1",
			Handler: "always_fail",
			Retry:   spool.RetryPolicy{MaxAttempts: 2},
		}},
	})
	if err == nil || res.Status != spool.WorkflowStatusFailed {
		t.Fatalf("expected workflow failure, got status=%q err=%v", res.Status, err)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected step-level MaxAttempts=2, got %d calls", calls.Load())
	}

	dlq, err := st.ListDLQ(context.Background())
	if err != nil {
		t.Fatalf("ListDLQ() error = %v", err)
	}
	if len(dlq) != 1 || dlq[0].Attempts != 2 || dlq[0].LastError != "connection refused" {
		t.Fatalf("unexpected DLQ entry: %+v", dlq)
	}
}

func TestEngine_CrashResumeSkipsCompletedAndRunsDiamond(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st, path := openTestSQLite(t)

	wf := spool.Workflow{
		ID: "wf-crash",
		Steps: []spool.Step{
			{ID: "charge", Handler: "charge"},
			{ID: "reserve", Handler: "reserve", DependsOn: []string{"charge"}},
			{ID: "email", Handler: "email", DependsOn: []string{"charge"}},
			{ID: "ship", Handler: "ship", DependsOn: []string{"reserve", "email"}},
		},
	}

	t0 := time.Now().UTC().Add(-time.Second)
	err := st.CreateWorkflow(ctx, wf, []spool.StepRecord{
		{StepID: "charge", Handler: "charge", Status: spool.StepStatusCompleted, Attempt: 1, Output: json.RawMessage(`{"tx":"tx_saved"}`), StartedAt: t0, FinishedAt: t0.Add(5 * time.Millisecond)},
		{StepID: "reserve", Handler: "reserve", Status: spool.StepStatusRunning, Attempt: 1, StartedAt: t0.Add(6 * time.Millisecond)},
		{StepID: "email", Handler: "email", Status: spool.StepStatusNotStarted},
		{StepID: "ship", Handler: "ship", Status: spool.StepStatusNotStarted},
	}, t0)
	if err != nil {
		t.Fatalf("CreateWorkflow() error = %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	reopened, err := spool.OpenSQLite(path)
	if err != nil {
		t.Fatalf("OpenSQLite() error = %v", err)
	}
	defer func() { _ = reopened.Close() }()

	eng := spool.NewEngine(
		spool.WithStore(reopened),
		spool.WithDefaultRetry(spool.RetryPolicy{MaxAttempts: 3, BaseBackoff: 5 * time.Millisecond, MaxBackoff: 10 * time.Millisecond}),
	)

	var chargeCalls, reserveCalls, emailCalls, shipCalls atomic.Int32
	mustRegister(t, eng, "charge", func(_ context.Context, _ json.RawMessage) (json.RawMessage, error) {
		chargeCalls.Add(1)
		return nil, nil
	})
	mustRegister(t, eng, "reserve", func(_ context.Context, _ json.RawMessage) (json.RawMessage, error) {
		reserveCalls.Add(1)
		return json.RawMessage(`{"reserved":true}`), nil
	})
	mustRegister(t, eng, "email", func(_ context.Context, _ json.RawMessage) (json.RawMessage, error) {
		emailCalls.Add(1)
		return json.RawMessage(`{"sent":true}`), nil
	})
	mustRegister(t, eng, "ship", func(_ context.Context, _ json.RawMessage) (json.RawMessage, error) {
		shipCalls.Add(1)
		return json.RawMessage(`{"shipped":true}`), nil
	})

	res, err := eng.Resume(ctx, "wf-crash")
	if err != nil {
		t.Fatalf("Resume() error = %v", err)
	}
	if res.Status != spool.WorkflowStatusCompleted {
		t.Fatalf("res.Status = %q, want completed", res.Status)
	}
	if chargeCalls.Load() != 0 {
		t.Fatalf("chargeCalls = %d, want 0 (completed step must not re-run)", chargeCalls.Load())
	}
	if string(res.Steps["charge"].Output) != `{"tx":"tx_saved"}` {
		t.Fatalf("lost saved charge output: %q", res.Steps["charge"].Output)
	}
	if reserveCalls.Load() != 1 || res.Steps["reserve"].Attempt != 2 {
		t.Fatalf("expected reserve Attempt=2 (1+1), got calls=%d attempt=%d", reserveCalls.Load(), res.Steps["reserve"].Attempt)
	}
	if emailCalls.Load() != 1 || shipCalls.Load() != 1 {
		t.Fatalf("expected email=1 ship=1, got email=%d ship=%d", emailCalls.Load(), shipCalls.Load())
	}
}

func TestEngine_CrashAtMaxAttemptsGoesToDLQOnResume(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st, _ := openTestSQLite(t)

	wf := spool.Workflow{
		ID:    "wf-poison",
		Steps: []spool.Step{{ID: "bad", Handler: "bad"}},
	}
	if err := st.CreateWorkflow(ctx, wf, []spool.StepRecord{
		{StepID: "bad", Handler: "bad", Status: spool.StepStatusRunning, Attempt: 3, StartedAt: time.Now().UTC()},
	}, time.Now().UTC()); err != nil {
		t.Fatalf("CreateWorkflow() error = %v", err)
	}

	eng := spool.NewEngine(spool.WithStore(st))
	var calls atomic.Int32
	mustRegister(t, eng, "bad", func(_ context.Context, _ json.RawMessage) (json.RawMessage, error) {
		calls.Add(1)
		return nil, nil
	})

	res, err := eng.Resume(ctx, "wf-poison")
	if err == nil || res.Status != spool.WorkflowStatusFailed {
		t.Fatalf("expected failed workflow, got status=%q err=%v", res.Status, err)
	}
	if calls.Load() != 0 {
		t.Fatalf("expected 0 executions after crashing at max attempts, got %d", calls.Load())
	}

	dlq, err := st.ListDLQ(ctx)
	if err != nil {
		t.Fatalf("ListDLQ() error = %v", err)
	}
	if len(dlq) != 1 || dlq[0].WorkflowID != "wf-poison" || dlq[0].Attempts != 3 {
		t.Fatalf("unexpected DLQ: %+v", dlq)
	}
}

func TestEngine_ResumeAll_ConcurrentWorkflows(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st, _ := openTestSQLite(t)

	t0 := time.Now().UTC()
	for _, id := range []string{"wf-r1", "wf-r2"} {
		wf := spool.Workflow{ID: id, Steps: []spool.Step{{ID: "s1", Handler: "work"}}}
		if err := st.CreateWorkflow(ctx, wf, []spool.StepRecord{{StepID: "s1", Handler: "work", Status: spool.StepStatusNotStarted}}, t0); err != nil {
			t.Fatalf("CreateWorkflow(%s) error = %v", id, err)
		}
	}

	eng := spool.NewEngine(spool.WithStore(st))
	var workCalls atomic.Int32
	mustRegister(t, eng, "work", func(_ context.Context, _ json.RawMessage) (json.RawMessage, error) {
		workCalls.Add(1)
		return json.RawMessage(`{"done":true}`), nil
	})

	results, err := eng.ResumeAll(ctx)
	if err != nil {
		t.Fatalf("ResumeAll() error = %v", err)
	}
	if len(results) != 2 || workCalls.Load() != 2 {
		t.Fatalf("unexpected ResumeAll results=%d calls=%d", len(results), workCalls.Load())
	}
}
