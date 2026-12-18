package spool

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func waitForRun(t *testing.T, ctx context.Context, eng *Engine, runID string, timeout time.Duration) *RunRecord {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		run, err := eng.GetRun(ctx, runID)
		if err != nil {
			t.Fatalf("GetRun(%s): %v", runID, err)
		}
		if run.Status != WorkflowStatusRunning {
			return run
		}
		time.Sleep(10 * time.Millisecond)
	}
	run, _ := eng.GetRun(ctx, runID)
	t.Fatalf("run %s timed out in status %v", runID, run)
	return nil
}

func TestEngine_RegisterAndSubmitValidation(t *testing.T) {
	store := openTestSQLite(t)
	eng := NewEngine(WithStore(store))

	if err := eng.Register("", func(ctx context.Context, in json.RawMessage) (json.RawMessage, error) { return nil, nil }); !errors.Is(err, ErrInvalidHandler) {
		t.Fatalf("empty handler name = %v, want ErrInvalidHandler", err)
	}
	if err := eng.Register("ok", nil); !errors.Is(err, ErrInvalidHandler) {
		t.Fatalf("nil handler = %v, want ErrInvalidHandler", err)
	}
	noop := func(ctx context.Context, in json.RawMessage) (json.RawMessage, error) { return in, nil }
	if err := eng.Register("ok", noop); err != nil {
		t.Fatalf("Register ok: %v", err)
	}
	if err := eng.Register("ok", noop); !errors.Is(err, ErrInvalidHandler) {
		t.Fatalf("duplicate Register = %v, want ErrInvalidHandler", err)
	}

	if _, err := eng.Submit(context.Background(), Workflow{Steps: []Step{{ID: "a", Handler: "missing"}}}); !errors.Is(err, ErrUnknownHandler) {
		t.Fatalf("Submit unknown handler = %v, want ErrUnknownHandler", err)
	}
}

func TestEngine_DiamondDAGAndMultiRunAcrossWorkers(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store := openTestSQLite(t)
	eng := NewEngine(WithStore(store))

	var inFlight atomic.Int32
	var maxInFlight atomic.Int32
	recordConcurrency := func(d time.Duration) {
		cur := inFlight.Add(1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		time.Sleep(d)
		inFlight.Add(-1)
	}

	_ = eng.Register("charge", func(ctx context.Context, in json.RawMessage) (json.RawMessage, error) {
		// Mutate local input slice to verify bytes.Clone isolates persisted input.
		if len(in) > 0 {
			in[0] = 'X'
		}
		return json.RawMessage(`{"paid":true}`), nil
	})
	_ = eng.Register("reserve", func(ctx context.Context, in json.RawMessage) (json.RawMessage, error) {
		recordConcurrency(40 * time.Millisecond)
		return json.RawMessage(`{"reserved":true}`), nil
	})
	_ = eng.Register("email", func(ctx context.Context, in json.RawMessage) (json.RawMessage, error) {
		recordConcurrency(40 * time.Millisecond)
		return json.RawMessage(`{"emailed":true}`), nil
	})
	_ = eng.Register("ship", func(ctx context.Context, in json.RawMessage) (json.RawMessage, error) {
		var merged map[string]json.RawMessage
		if err := json.Unmarshal(in, &merged); err != nil {
			return nil, err
		}
		if len(merged["reserve"]) == 0 || len(merged["email"]) == 0 {
			return nil, errors.New("missing parent outputs")
		}
		return json.RawMessage(`{"shipped":true}`), nil
	})

	wfID, err := eng.Submit(ctx, Workflow{
		Steps: []Step{
			{ID: "charge", Handler: "charge"},
			{ID: "reserve", Handler: "reserve", DependsOn: []string{"charge"}},
			{ID: "email", Handler: "email", DependsOn: []string{"charge"}},
			{ID: "ship", Handler: "ship", DependsOn: []string{"reserve", "email"}},
		},
	})
	if err != nil || wfID == "" {
		t.Fatalf("Submit = (%q, %v)", wfID, err)
	}

	run1, err := eng.Trigger(ctx, wfID, json.RawMessage(`{"order":101}`))
	if err != nil {
		t.Fatalf("Trigger run1: %v", err)
	}
	run2, err := eng.Trigger(ctx, wfID, json.RawMessage(`{"order":102}`))
	if err != nil {
		t.Fatalf("Trigger run2: %v", err)
	}

	w1 := NewWorker(eng, WorkerConfig{WorkerID: "worker-1", Concurrency: 2, PollInterval: 5 * time.Millisecond, LeaseTTL: 500 * time.Millisecond})
	w2 := NewWorker(eng, WorkerConfig{WorkerID: "worker-2", Concurrency: 2, PollInterval: 5 * time.Millisecond, LeaseTTL: 500 * time.Millisecond, DisableReaper: true})

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); _ = w1.Run(ctx) }()
	go func() { defer wg.Done(); _ = w2.Run(ctx) }()

	r1 := waitForRun(t, ctx, eng, run1, 3*time.Second)
	r2 := waitForRun(t, ctx, eng, run2, 3*time.Second)
	cancel()
	wg.Wait()

	if r1.Status != WorkflowStatusCompleted || r2.Status != WorkflowStatusCompleted {
		t.Fatalf("statuses = (%s, %s), want completed", r1.Status, r2.Status)
	}
	if string(r1.Input) != `{"order":101}` || string(r2.Input) != `{"order":102}` {
		t.Fatalf("run inputs mutated: %s, %s", r1.Input, r2.Input)
	}
	if maxInFlight.Load() < 2 {
		t.Fatalf("maxInFlight = %d, want >= 2 parallel steps", maxInFlight.Load())
	}

	history, err := eng.ListRuns(context.Background(), wfID)
	if err != nil || len(history) != 2 {
		t.Fatalf("ListRuns = (%d, %v), want 2", len(history), err)
	}
}

func TestEngine_FailFastCancelsSiblingViaHeartbeat(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store := openTestSQLite(t)
	eng := NewEngine(WithStore(store), WithDefaultRetry(RetryPolicy{MaxAttempts: 1}))

	siblingCancelled := make(chan struct{})
	_ = eng.Register("fail_fast", func(ctx context.Context, in json.RawMessage) (json.RawMessage, error) {
		time.Sleep(15 * time.Millisecond)
		return nil, NonRetryable(errors.New("boom"))
	})
	_ = eng.Register("slow_sibling", func(ctx context.Context, in json.RawMessage) (json.RawMessage, error) {
		<-ctx.Done()
		close(siblingCancelled)
		return nil, ctx.Err()
	})

	wfID, err := eng.Submit(ctx, Workflow{
		DrainOnFail: false,
		Steps: []Step{
			{ID: "a", Handler: "fail_fast"},
			{ID: "b", Handler: "slow_sibling"},
		},
	})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	runID, err := eng.Trigger(ctx, wfID, nil)
	if err != nil {
		t.Fatalf("Trigger: %v", err)
	}

	w := NewWorker(eng, WorkerConfig{
		Concurrency:       2,
		PollInterval:      5 * time.Millisecond,
		LeaseTTL:          150 * time.Millisecond,
		HeartbeatInterval: 20 * time.Millisecond,
		ReaperInterval:    50 * time.Millisecond,
	})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _ = w.Run(ctx) }()

	select {
	case <-siblingCancelled:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Heartbeat to cancel slow sibling")
	}

	run := waitForRun(t, ctx, eng, runID, 2*time.Second)
	cancel()
	wg.Wait()

	if run.Status != WorkflowStatusFailed || run.Steps["b"].Status != StepStatusCancelled {
		t.Fatalf("unexpected run state: status=%s b=%s", run.Status, run.Steps["b"].Status)
	}
}

func TestEngine_PanicRecoveryAndDrainOnFail(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store := openTestSQLite(t)
	eng := NewEngine(WithStore(store), WithDefaultRetry(RetryPolicy{MaxAttempts: 1}))

	_ = eng.Register("panicker", func(ctx context.Context, in json.RawMessage) (json.RawMessage, error) {
		panic("unexpected nil")
	})
	_ = eng.Register("slow_ok", func(ctx context.Context, in json.RawMessage) (json.RawMessage, error) {
		time.Sleep(50 * time.Millisecond)
		return json.RawMessage(`{"finished":true}`), nil
	})

	wfID, err := eng.Submit(ctx, Workflow{
		DrainOnFail: true,
		Steps: []Step{
			{ID: "p", Handler: "panicker"},
			{ID: "s", Handler: "slow_ok"},
		},
	})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	runID, err := eng.Trigger(ctx, wfID, nil)
	if err != nil {
		t.Fatalf("Trigger: %v", err)
	}

	w := NewWorker(eng, WorkerConfig{Concurrency: 2, PollInterval: 5 * time.Millisecond, LeaseTTL: 500 * time.Millisecond})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _ = w.Run(ctx) }()

	run := waitForRun(t, ctx, eng, runID, 3*time.Second)
	cancel()
	wg.Wait()

	if run.Status != WorkflowStatusFailed {
		t.Fatalf("run.Status = %s, want failed", run.Status)
	}
	if run.Steps["p"].Status != StepStatusFailed || run.Steps["s"].Status != StepStatusCompleted {
		t.Fatalf("unexpected step statuses: p=%s s=%s", run.Steps["p"].Status, run.Steps["s"].Status)
	}
}
