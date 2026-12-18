package spool_test

import (
	"context"
	"encoding/json"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"spool"
)

func TestEngine_Register(t *testing.T) {
	t.Parallel()

	eng := spool.NewEngine()
	if err := eng.Register("", noopHandler); !errors.Is(err, spool.ErrInvalidHandler) {
		t.Fatalf("Register empty name error = %v, want ErrInvalidHandler", err)
	}
	if err := eng.Register("ok", nil); !errors.Is(err, spool.ErrInvalidHandler) {
		t.Fatalf("Register nil handler error = %v, want ErrInvalidHandler", err)
	}
	if err := eng.Register("ok", noopHandler); err != nil {
		t.Fatalf("Register valid error = %v", err)
	}
	if err := eng.Register("ok", noopHandler); !errors.Is(err, spool.ErrInvalidHandler) {
		t.Fatalf("Register duplicate error = %v, want ErrInvalidHandler", err)
	}
}

func TestEngine_Run_DiamondParallelAndOnce(t *testing.T) {
	t.Parallel()

	eng := spool.NewEngine()

	var (
		activeBranches atomic.Int32
		maxParallel    atomic.Int32
		shipCalls      atomic.Int32
		mu             sync.Mutex
		order          []string
	)

	record := func(id string) {
		mu.Lock()
		order = append(order, id)
		mu.Unlock()
	}

	mustRegister(t, eng, "charge", func(_ context.Context, in json.RawMessage) (json.RawMessage, error) {
		record("charge")
		return json.RawMessage(`{"tx":"tx_1"}`), nil
	})
	mustRegister(t, eng, "branch", func(_ context.Context, in json.RawMessage) (json.RawMessage, error) {
		cur := activeBranches.Add(1)
		for {
			prev := maxParallel.Load()
			if cur <= prev || maxParallel.CompareAndSwap(prev, cur) {
				break
			}
		}
		time.Sleep(30 * time.Millisecond)
		activeBranches.Add(-1)
		record(string(in))
		return json.RawMessage(`{"ok":true}`), nil
	})
	mustRegister(t, eng, "ship", func(_ context.Context, _ json.RawMessage) (json.RawMessage, error) {
		shipCalls.Add(1)
		record("ship")
		return json.RawMessage(`{"shipped":true}`), nil
	})

	wf := spool.Workflow{
		ID: "checkout-1",
		Steps: []spool.Step{
			{ID: "charge", Handler: "charge", Input: json.RawMessage(`{"amt":500}`)},
			{ID: "reserve", Handler: "branch", DependsOn: []string{"charge"}, Input: json.RawMessage(`"reserve"`)},
			{ID: "email", Handler: "branch", DependsOn: []string{"charge"}, Input: json.RawMessage(`"email"`)},
			{ID: "ship", Handler: "ship", DependsOn: []string{"reserve", "email"}},
		},
	}

	res, err := eng.Run(context.Background(), wf)
	if err != nil {
		t.Fatalf("Run() unexpected error: %v", err)
	}
	if res.Status != spool.WorkflowStatusCompleted {
		t.Fatalf("res.Status = %q, want completed", res.Status)
	}
	if maxParallel.Load() != 2 {
		t.Fatalf("maxParallel = %d, want 2 (reserve and email concurrent)", maxParallel.Load())
	}
	if shipCalls.Load() != 1 {
		t.Fatalf("shipCalls = %d, want 1", shipCalls.Load())
	}
	if order[0] != "charge" || order[len(order)-1] != "ship" {
		t.Fatalf("unexpected execution order: %v", order)
	}
	if string(res.Steps["charge"].Input) != `{"amt":500}` || string(res.Steps["charge"].Output) != `{"tx":"tx_1"}` {
		t.Fatalf("unexpected charge IO: %+v", res.Steps["charge"])
	}
	if res.Duration <= 0 || res.Steps["reserve"].Duration <= 0 {
		t.Fatalf("expected positive durations, got workflow=%v reserve=%v", res.Duration, res.Steps["reserve"].Duration)
	}
}

func TestEngine_Run_FailFastCancelsSibling(t *testing.T) {
	t.Parallel()

	eng := spool.NewEngine()
	errBoom := errors.New("card declined")
	siblingCancelled := make(chan struct{})

	mustRegister(t, eng, "root", noopHandler)
	mustRegister(t, eng, "fail", func(_ context.Context, _ json.RawMessage) (json.RawMessage, error) {
		time.Sleep(15 * time.Millisecond)
		return nil, errBoom
	})
	mustRegister(t, eng, "slow", func(ctx context.Context, _ json.RawMessage) (json.RawMessage, error) {
		<-ctx.Done()
		close(siblingCancelled)
		return nil, ctx.Err()
	})
	mustRegister(t, eng, "after", noopHandler)

	wf := spool.Workflow{
		ID: "fail-fast",
		Steps: []spool.Step{
			{ID: "A", Handler: "root"},
			{ID: "B", Handler: "fail", DependsOn: []string{"A"}},
			{ID: "C", Handler: "slow", DependsOn: []string{"A"}},
			{ID: "D", Handler: "after", DependsOn: []string{"B", "C"}},
		},
	}

	res, err := eng.Run(context.Background(), wf)
	if !errors.Is(err, errBoom) {
		t.Fatalf("Run() error = %v, want %v", err, errBoom)
	}
	select {
	case <-siblingCancelled:
	default:
		t.Fatal("expected sibling C to be cancelled under fail-fast default")
	}

	if res.Status != spool.WorkflowStatusFailed {
		t.Fatalf("res.Status = %q, want failed", res.Status)
	}
	if res.Steps["B"].Status != spool.StepStatusFailed {
		t.Fatalf("B.Status = %q, want failed", res.Steps["B"].Status)
	}
	if res.Steps["C"].Status != spool.StepStatusCancelled {
		t.Fatalf("C.Status = %q, want cancelled", res.Steps["C"].Status)
	}
	if res.Steps["D"].Status != spool.StepStatusNotStarted {
		t.Fatalf("D.Status = %q, want not_started", res.Steps["D"].Status)
	}
}

func TestEngine_Run_DrainOnFailLetsSiblingsFinish(t *testing.T) {
	t.Parallel()

	eng := spool.NewEngine()
	errB := errors.New("b failed")
	errC := errors.New("c failed")

	mustRegister(t, eng, "root", noopHandler)
	mustRegister(t, eng, "failB", func(_ context.Context, _ json.RawMessage) (json.RawMessage, error) {
		time.Sleep(10 * time.Millisecond)
		return nil, errB
	})
	mustRegister(t, eng, "failC", func(ctx context.Context, _ json.RawMessage) (json.RawMessage, error) {
		select {
		case <-time.After(35 * time.Millisecond):
			return nil, errC
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	mustRegister(t, eng, "after", noopHandler)

	wf := spool.Workflow{
		ID:          "drain",
		DrainOnFail: true,
		Steps: []spool.Step{
			{ID: "A", Handler: "root"},
			{ID: "B", Handler: "failB", DependsOn: []string{"A"}},
			{ID: "C", Handler: "failC", DependsOn: []string{"A"}},
			{ID: "D", Handler: "after", DependsOn: []string{"B", "C"}},
		},
	}

	res, err := eng.Run(context.Background(), wf)
	if !errors.Is(err, errB) || !errors.Is(err, errC) {
		t.Fatalf("Run() error = %v, want both %v and %v", err, errB, errC)
	}
	if res.Steps["C"].Status != spool.StepStatusFailed {
		t.Fatalf("C.Status = %q, want failed (not cancelled)", res.Steps["C"].Status)
	}
	if res.Steps["D"].Status != spool.StepStatusNotStarted {
		t.Fatalf("D.Status = %q, want not_started", res.Steps["D"].Status)
	}
}

func TestEngine_Run_PanicRecoveredAndInputCloned(t *testing.T) {
	t.Parallel()

	eng := spool.NewEngine()
	mustRegister(t, eng, "mutator", func(_ context.Context, in json.RawMessage) (json.RawMessage, error) {
		in[0] = 'X'
		return json.RawMessage(`{"mutated":true}`), nil
	})
	mustRegister(t, eng, "panicker", func(_ context.Context, _ json.RawMessage) (json.RawMessage, error) {
		panic("boom")
	})

	wf := spool.Workflow{
		ID: "safety",
		Steps: []spool.Step{
			{ID: "mutate", Handler: "mutator", Input: json.RawMessage(`{"k":1}`)},
			{ID: "panic", Handler: "panicker", DependsOn: []string{"mutate"}},
		},
	}

	res, err := eng.Run(context.Background(), wf)
	if !errors.Is(err, spool.ErrStepPanicked) {
		t.Fatalf("Run() error = %v, want ErrStepPanicked", err)
	}
	if string(res.Steps["mutate"].Input) != `{"k":1}` {
		t.Fatalf("StepResult.Input was mutated: %q", res.Steps["mutate"].Input)
	}
	if res.Steps["panic"].Status != spool.StepStatusFailed {
		t.Fatalf("panic.Status = %q, want failed", res.Steps["panic"].Status)
	}
}

func TestEngine_Run_CallerContextCancelAndNoLeak(t *testing.T) {
	eng := spool.NewEngine()
	mustRegister(t, eng, "blocked", func(ctx context.Context, _ json.RawMessage) (json.RawMessage, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	mustRegister(t, eng, "after", noopHandler)

	wf := spool.Workflow{
		ID: "cancel-me",
		Steps: []spool.Step{
			{ID: "S1", Handler: "blocked"},
			{ID: "S2", Handler: "after", DependsOn: []string{"S1"}},
		},
	}

	beforeGoroutines := runtime.NumGoroutine()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	res, err := eng.Run(ctx, wf)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Run() error = %v, want DeadlineExceeded", err)
	}
	if res.Status != spool.WorkflowStatusCancelled {
		t.Fatalf("res.Status = %q, want cancelled", res.Status)
	}
	if res.Steps["S1"].Status != spool.StepStatusCancelled || res.Steps["S2"].Status != spool.StepStatusNotStarted {
		t.Fatalf("unexpected step statuses: S1=%q S2=%q", res.Steps["S1"].Status, res.Steps["S2"].Status)
	}

	time.Sleep(10 * time.Millisecond)
	if after := runtime.NumGoroutine(); after > beforeGoroutines {
		t.Fatalf("goroutine leak: before=%d after=%d", beforeGoroutines, after)
	}
}

func mustRegister(t *testing.T, eng *spool.Engine, name string, fn spool.Handler) {
	t.Helper()
	if err := eng.Register(name, fn); err != nil {
		t.Fatalf("Register(%q) unexpected error: %v", name, err)
	}
}
