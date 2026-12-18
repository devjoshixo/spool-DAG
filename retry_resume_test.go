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

func TestWorker_RetryThenSucceedAndNonRetryableDLQ(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store := openTestSQLite(t)
	eng := NewEngine(
		WithStore(store),
		WithDefaultRetry(RetryPolicy{MaxAttempts: 3, BaseBackoff: 10 * time.Millisecond, MaxBackoff: 25 * time.Millisecond}),
	)

	var flakyCalls atomic.Int32
	_ = eng.Register("flaky", func(ctx context.Context, in json.RawMessage) (json.RawMessage, error) {
		n := flakyCalls.Add(1)
		if n < 3 {
			return nil, errors.New("503 service unavailable")
		}
		return json.RawMessage(`{"ok":true}`), nil
	})
	_ = eng.Register("perm_fail", func(ctx context.Context, in json.RawMessage) (json.RawMessage, error) {
		return nil, NonRetryable(errors.New("insufficient balance"))
	})

	wfOK, err := eng.Submit(ctx, Workflow{Steps: []Step{{ID: "s1", Handler: "flaky"}}})
	if err != nil {
		t.Fatalf("Submit wfOK: %v", err)
	}
	wfDLQ, err := eng.Submit(ctx, Workflow{Steps: []Step{{ID: "s2", Handler: "perm_fail"}}})
	if err != nil {
		t.Fatalf("Submit wfDLQ: %v", err)
	}

	runOK, _ := eng.Trigger(ctx, wfOK, nil)
	runDLQ, _ := eng.Trigger(ctx, wfDLQ, nil)

	w := NewWorker(eng, WorkerConfig{Concurrency: 2, PollInterval: 5 * time.Millisecond, LeaseTTL: 500 * time.Millisecond})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _ = w.Run(ctx) }()

	rOK := waitForRun(t, ctx, eng, runOK, 3*time.Second)
	rDLQ := waitForRun(t, ctx, eng, runDLQ, 3*time.Second)
	cancel()
	wg.Wait()

	if rOK.Status != WorkflowStatusCompleted || rOK.Steps["s1"].Attempt != 3 {
		t.Fatalf("unexpected flaky run: status=%s attempts=%d", rOK.Status, rOK.Steps["s1"].Attempt)
	}
	if rDLQ.Status != WorkflowStatusFailed || rDLQ.Steps["s2"].Attempt != 1 {
		t.Fatalf("unexpected DLQ run: status=%s attempts=%d", rDLQ.Status, rDLQ.Steps["s2"].Attempt)
	}

	dlq, err := store.ListDLQ(context.Background())
	if err != nil || len(dlq) != 1 || dlq[0].RunID != runDLQ {
		t.Fatalf("unexpected DLQ: %+v, err=%v", dlq, err)
	}
}

func TestWorker_ZombieFencedOutAfterLeaseExpiryAndReap(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store := openTestSQLite(t)
	eng := NewEngine(WithStore(store), WithDefaultRetry(RetryPolicy{MaxAttempts: 2}))

	var execCount atomic.Int32
	zombieStarted := make(chan struct{})
	releaseZombie := make(chan struct{})

	_ = eng.Register("work", func(ctx context.Context, in json.RawMessage) (json.RawMessage, error) {
		n := execCount.Add(1)
		if n == 1 {
			close(zombieStarted)
			<-releaseZombie
			return json.RawMessage(`{"from":"zombie"}`), nil
		}
		return json.RawMessage(`{"from":"healthy"}`), nil
	})

	wfID, err := eng.Submit(ctx, Workflow{Steps: []Step{{ID: "step", Handler: "work"}}})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	runID, err := eng.Trigger(ctx, wfID, nil)
	if err != nil {
		t.Fatalf("Trigger: %v", err)
	}

	// Simulate worker-1 claiming the step with a short 50ms lease and then freezing without heartbeating.
	claim1, err := store.ClaimStep(ctx, "zombie-worker", 50*time.Millisecond, time.Now().UTC())
	if err != nil || claim1 == nil {
		t.Fatalf("ClaimStep zombie = (%+v, %v)", claim1, err)
	}

	// Run zombie handler in background, wait past its 50ms lease, then start healthy worker + reaper.
	zombieDone := make(chan struct{})
	go func() {
		defer close(zombieDone)
		fn, _ := eng.handlerFor(claim1.Handler)
		out, _ := invokeSafely(ctx, fn, claim1.Input)
		_ = store.CompleteStep(ctx, claim1.RunID, claim1.StepID, "zombie-worker", claim1.FenceToken, out, time.Now().UTC())
	}()

	<-zombieStarted
	time.Sleep(80 * time.Millisecond)

	healthy := NewWorker(eng, WorkerConfig{
		WorkerID:       "healthy-worker",
		Concurrency:    1,
		PollInterval:   5 * time.Millisecond,
		LeaseTTL:       500 * time.Millisecond,
		ReaperInterval: 10 * time.Millisecond,
	})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); _ = healthy.Run(ctx) }()

	run := waitForRun(t, ctx, eng, runID, 3*time.Second)

	// Unfreeze zombie worker; its late CompleteStep with fence_token=1 must not overwrite healthy worker's output.
	close(releaseZombie)
	<-zombieDone
	cancel()
	wg.Wait()

	finalRun, err := eng.GetRun(context.Background(), runID)
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if run.Status != WorkflowStatusCompleted || string(finalRun.Steps["step"].Output) != `{"from":"healthy"}` {
		t.Fatalf("zombie overwrote healthy result: output=%s", finalRun.Steps["step"].Output)
	}
}
