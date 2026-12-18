package spool

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func openTestSQLite(t *testing.T) *SQLiteStore {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "spool-test.db")
	store, err := OpenSQLite(dbPath)
	if err != nil {
		t.Fatalf("OpenSQLite: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func TestSQLiteStore_WorkflowAndRuns(t *testing.T) {
	ctx := context.Background()
	store := openTestSQLite(t)

	tpl := WorkflowTemplate{
		ID: "wf-1",
		Workflow: Workflow{
			ID: "wf-1",
			Steps: []Step{
				{ID: "a", Handler: "h1"},
				{ID: "b", Handler: "h2", DependsOn: []string{"a"}},
			},
		},
		Dependents: map[string][]string{"a": {"b"}},
		CreatedAt:  time.Unix(100, 0).UTC(),
	}

	if err := store.CreateWorkflow(ctx, tpl); err != nil {
		t.Fatalf("CreateWorkflow: %v", err)
	}
	if err := store.CreateWorkflow(ctx, tpl); !errors.Is(err, ErrWorkflowExists) {
		t.Fatalf("duplicate CreateWorkflow = %v, want ErrWorkflowExists", err)
	}

	gotTpl, err := store.GetWorkflow(ctx, "wf-1")
	if err != nil {
		t.Fatalf("GetWorkflow: %v", err)
	}
	if gotTpl.ID != "wf-1" || len(gotTpl.Workflow.Steps) != 2 || len(gotTpl.Dependents["a"]) != 1 {
		t.Fatalf("unexpected template: %+v", gotTpl)
	}
	if _, err := store.GetWorkflow(ctx, "missing"); !errors.Is(err, ErrWorkflowNotFound) {
		t.Fatalf("GetWorkflow missing = %v, want ErrWorkflowNotFound", err)
	}

	for i, runID := range []string{"run-1", "run-2"} {
		run := RunRecord{
			RunID:      runID,
			WorkflowID: "wf-1",
			Status:     WorkflowStatusRunning,
			Input:      json.RawMessage(`{"order":1}`),
			CreatedAt:  time.Unix(200+int64(i), 0).UTC(),
		}
		steps := []StepRecord{
			{RunID: runID, StepID: "a", Handler: "h1", Status: StepStatusNotStarted, PendingDeps: 0, Dependents: []string{"b"}, MaxAttempts: 2},
			{RunID: runID, StepID: "b", Handler: "h2", Status: StepStatusNotStarted, PendingDeps: 1, DependsOn: []string{"a"}, MaxAttempts: 2},
		}
		if err := store.CreateRun(ctx, run, steps); err != nil {
			t.Fatalf("CreateRun(%s): %v", runID, err)
		}
	}

	runs, err := store.ListRuns(ctx, "wf-1")
	if err != nil {
		t.Fatalf("ListRuns: %v", err)
	}
	if len(runs) != 2 || runs[0].RunID != "run-2" || runs[1].RunID != "run-1" {
		t.Fatalf("unexpected runs order: %+v", runs)
	}

	gotRun, err := store.GetRun(ctx, "run-1")
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if gotRun.Status != WorkflowStatusRunning || len(gotRun.Steps) != 2 {
		t.Fatalf("unexpected GetRun: %+v", gotRun)
	}
}

func TestSQLiteStore_ClaimCompleteAndFencing(t *testing.T) {
	ctx := context.Background()
	store := openTestSQLite(t)

	tpl := WorkflowTemplate{
		ID: "wf-1",
		Workflow: Workflow{
			ID: "wf-1",
			Steps: []Step{
				{ID: "a", Handler: "h1"},
				{ID: "b", Handler: "h2", DependsOn: []string{"a"}},
			},
		},
		Dependents: map[string][]string{"a": {"b"}},
		CreatedAt:  time.Unix(100, 0).UTC(),
	}
	if err := store.CreateWorkflow(ctx, tpl); err != nil {
		t.Fatalf("CreateWorkflow: %v", err)
	}

	now := time.Unix(1000, 0).UTC()
	if err := store.CreateRun(ctx,
		RunRecord{RunID: "run-1", WorkflowID: "wf-1", Status: WorkflowStatusRunning, Input: json.RawMessage(`{"x":7}`), CreatedAt: now},
		[]StepRecord{
			{RunID: "run-1", StepID: "a", Handler: "h1", Status: StepStatusNotStarted, PendingDeps: 0, Dependents: []string{"b"}, MaxAttempts: 2},
			{RunID: "run-1", StepID: "b", Handler: "h2", Status: StepStatusNotStarted, PendingDeps: 1, DependsOn: []string{"a"}, MaxAttempts: 2},
		},
	); err != nil {
		t.Fatalf("CreateRun: %v", err)
	}

	claimA, err := store.ClaimStep(ctx, "worker-1", 10*time.Second, now)
	if err != nil || claimA == nil {
		t.Fatalf("ClaimStep A = (%v, %v)", claimA, err)
	}
	if claimA.StepID != "a" || claimA.FenceToken != 1 || claimA.Attempt != 1 || string(claimA.Input) != `{"x":7}` {
		t.Fatalf("unexpected claimA: %+v", claimA)
	}

	// Step B has pending_deps=1, so second claim must return nil.
	none, err := store.ClaimStep(ctx, "worker-2", 10*time.Second, now)
	if err != nil || none != nil {
		t.Fatalf("expected nil claim while B blocked, got (%+v, %v)", none, err)
	}

	// Wrong worker or stale fence token must fail with ErrStaleLease.
	if err := store.Heartbeat(ctx, "run-1", "a", "worker-2", 1, 10*time.Second, now.Add(time.Second)); !errors.Is(err, ErrStaleLease) {
		t.Fatalf("wrong owner Heartbeat = %v, want ErrStaleLease", err)
	}
	if err := store.Heartbeat(ctx, "run-1", "a", "worker-1", 99, 10*time.Second, now.Add(time.Second)); !errors.Is(err, ErrStaleLease) {
		t.Fatalf("wrong fence Heartbeat = %v, want ErrStaleLease", err)
	}
	if err := store.Heartbeat(ctx, "run-1", "a", "worker-1", 1, 10*time.Second, now.Add(time.Second)); err != nil {
		t.Fatalf("valid Heartbeat: %v", err)
	}

	if err := store.CompleteStep(ctx, "run-1", "a", "worker-1", 99, json.RawMessage(`{"y":9}`), now.Add(2*time.Second)); !errors.Is(err, ErrStaleLease) {
		t.Fatalf("stale CompleteStep = %v, want ErrStaleLease", err)
	}
	if err := store.CompleteStep(ctx, "run-1", "a", "worker-1", 1, json.RawMessage(`{"y":9}`), now.Add(2*time.Second)); err != nil {
		t.Fatalf("CompleteStep A: %v", err)
	}

	// Now Step B should be unlocked and inherit Step A's output.
	claimB, err := store.ClaimStep(ctx, "worker-2", 10*time.Second, now.Add(3*time.Second))
	if err != nil || claimB == nil {
		t.Fatalf("ClaimStep B = (%v, %v)", claimB, err)
	}
	if claimB.StepID != "b" || string(claimB.Input) != `{"y":9}` {
		t.Fatalf("unexpected claimB: %+v", claimB)
	}

	if err := store.CompleteStep(ctx, "run-1", "b", "worker-2", claimB.FenceToken, json.RawMessage(`{"done":true}`), now.Add(4*time.Second)); err != nil {
		t.Fatalf("CompleteStep B: %v", err)
	}

	run, err := store.GetRun(ctx, "run-1")
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if run.Status != WorkflowStatusCompleted {
		t.Fatalf("run.Status = %s, want completed", run.Status)
	}
}

func TestSQLiteStore_ReapExpiredLeasesAndDLQ(t *testing.T) {
	ctx := context.Background()
	store := openTestSQLite(t)

	tpl := WorkflowTemplate{
		ID:         "wf-reap",
		Workflow:   Workflow{ID: "wf-reap", Steps: []Step{{ID: "a", Handler: "h1"}}},
		Dependents: map[string][]string{},
		CreatedAt:  time.Unix(100, 0).UTC(),
	}
	if err := store.CreateWorkflow(ctx, tpl); err != nil {
		t.Fatalf("CreateWorkflow: %v", err)
	}

	now := time.Unix(2000, 0).UTC()
	if err := store.CreateRun(ctx,
		RunRecord{RunID: "run-reap", WorkflowID: "wf-reap", Status: WorkflowStatusRunning, CreatedAt: now},
		[]StepRecord{{RunID: "run-reap", StepID: "a", Handler: "h1", Status: StepStatusNotStarted, MaxAttempts: 2}},
	); err != nil {
		t.Fatalf("CreateRun: %v", err)
	}

	// Attempt 1 claimed by worker-1, then worker-1 dies.
	c1, err := store.ClaimStep(ctx, "worker-1", 5*time.Second, now)
	if err != nil || c1 == nil || c1.FenceToken != 1 {
		t.Fatalf("c1 = (%+v, %v)", c1, err)
	}

	reaped, err := store.ReapExpiredLeases(ctx, now.Add(6*time.Second))
	if err != nil || reaped != 1 {
		t.Fatalf("ReapExpiredLeases #1 = (%d, %v), want (1, nil)", reaped, err)
	}

	// Worker-1 wakes up late with stale fence token 1; must be rejected.
	if err := store.CompleteStep(ctx, "run-reap", "a", "worker-1", 1, json.RawMessage(`{}`), now.Add(7*time.Second)); !errors.Is(err, ErrStaleLease) {
		t.Fatalf("zombie worker CompleteStep = %v, want ErrStaleLease", err)
	}

	// Attempt 2 claimed by worker-2 (fence_token = 2), then worker-2 dies too -> exhausted -> DLQ.
	c2, err := store.ClaimStep(ctx, "worker-2", 5*time.Second, now.Add(7*time.Second))
	if err != nil || c2 == nil || c2.FenceToken != 2 || c2.Attempt != 2 {
		t.Fatalf("c2 = (%+v, %v)", c2, err)
	}

	reaped2, err := store.ReapExpiredLeases(ctx, now.Add(15*time.Second))
	if err != nil || reaped2 != 1 {
		t.Fatalf("ReapExpiredLeases #2 = (%d, %v), want (1, nil)", reaped2, err)
	}

	run, err := store.GetRun(ctx, "run-reap")
	if err != nil {
		t.Fatalf("GetRun: %v", err)
	}
	if run.Status != WorkflowStatusFailed || run.Steps["a"].Status != StepStatusFailed {
		t.Fatalf("unexpected run/step after exhaustion: %+v", run)
	}

	dlq, err := store.ListDLQ(ctx)
	if err != nil {
		t.Fatalf("ListDLQ: %v", err)
	}
	if len(dlq) != 1 || dlq[0].RunID != "run-reap" || dlq[0].Attempts != 2 {
		t.Fatalf("unexpected dlq: %+v", dlq)
	}
}

func TestSQLiteStore_FailFastAndDrainOnFailGuards(t *testing.T) {
	ctx := context.Background()
	store := openTestSQLite(t)
	now := time.Unix(3000, 0).UTC()

	// 1. Fail-fast (DrainOnFail=false): sibling must not be mutated or reaped after run fails.
	if err := store.CreateWorkflow(ctx, WorkflowTemplate{
		ID:         "wf-ff",
		Workflow:   Workflow{ID: "wf-ff", DrainOnFail: false, Steps: []Step{{ID: "a", Handler: "h"}, {ID: "b", Handler: "h"}}},
		Dependents: map[string][]string{},
		CreatedAt:  now,
	}); err != nil {
		t.Fatalf("CreateWorkflow ff: %v", err)
	}
	if err := store.CreateRun(ctx,
		RunRecord{RunID: "run-ff", WorkflowID: "wf-ff", Status: WorkflowStatusRunning, DrainOnFail: false, CreatedAt: now},
		[]StepRecord{
			{RunID: "run-ff", StepID: "a", Handler: "h", Status: StepStatusNotStarted, MaxAttempts: 2},
			{RunID: "run-ff", StepID: "b", Handler: "h", Status: StepStatusNotStarted, MaxAttempts: 2},
		},
	); err != nil {
		t.Fatalf("CreateRun ff: %v", err)
	}

	cA, _ := store.ClaimStep(ctx, "w1", 5*time.Second, now)
	cB, _ := store.ClaimStep(ctx, "w2", 5*time.Second, now)
	if err := store.FailStep(ctx, "run-ff", cA.StepID, "w1", cA.FenceToken, "boom", nil, true, now.Add(time.Second)); err != nil {
		t.Fatalf("FailStep a: %v", err)
	}

	// Stale owner must get ErrStaleLease even after run terminated.
	if err := store.Heartbeat(ctx, "run-ff", cB.StepID, "wrong-worker", 99, 5*time.Second, now.Add(2*time.Second)); !errors.Is(err, ErrStaleLease) {
		t.Fatalf("stale Heartbeat = %v, want ErrStaleLease", err)
	}
	// Real owner gets ErrRunNotRunning on Heartbeat / CompleteStep / FailStep.
	if err := store.Heartbeat(ctx, "run-ff", cB.StepID, "w2", cB.FenceToken, 5*time.Second, now.Add(2*time.Second)); !errors.Is(err, ErrRunNotRunning) {
		t.Fatalf("owner Heartbeat after fail = %v, want ErrRunNotRunning", err)
	}
	if err := store.CompleteStep(ctx, "run-ff", cB.StepID, "w2", cB.FenceToken, nil, now.Add(2*time.Second)); !errors.Is(err, ErrRunNotRunning) {
		t.Fatalf("CompleteStep after fail = %v, want ErrRunNotRunning", err)
	}
	if err := store.FailStep(ctx, "run-ff", cB.StepID, "w2", cB.FenceToken, "err", nil, false, now.Add(2*time.Second)); !errors.Is(err, ErrRunNotRunning) {
		t.Fatalf("FailStep after fail = %v, want ErrRunNotRunning", err)
	}
	reaped, err := store.ReapExpiredLeases(ctx, now.Add(10*time.Second))
	if err != nil || reaped != 0 {
		t.Fatalf("ReapExpiredLeases on failed run = (%d, %v), want (0, nil)", reaped, err)
	}

	// 2. DrainOnFail=true preserves runs.err_msg when last sibling completes.
	if err := store.CreateWorkflow(ctx, WorkflowTemplate{
		ID:         "wf-drain",
		Workflow:   Workflow{ID: "wf-drain", DrainOnFail: true, Steps: []Step{{ID: "a", Handler: "h"}, {ID: "b", Handler: "h"}}},
		Dependents: map[string][]string{},
		CreatedAt:  now,
	}); err != nil {
		t.Fatalf("CreateWorkflow drain: %v", err)
	}
	if err := store.CreateRun(ctx,
		RunRecord{RunID: "run-drain", WorkflowID: "wf-drain", Status: WorkflowStatusRunning, DrainOnFail: true, CreatedAt: now},
		[]StepRecord{
			{RunID: "run-drain", StepID: "a", Handler: "h", Status: StepStatusNotStarted, MaxAttempts: 1},
			{RunID: "run-drain", StepID: "b", Handler: "h", Status: StepStatusNotStarted, MaxAttempts: 1},
		},
	); err != nil {
		t.Fatalf("CreateRun drain: %v", err)
	}

	dA, _ := store.ClaimStep(ctx, "w1", 5*time.Second, now)
	dB, _ := store.ClaimStep(ctx, "w2", 5*time.Second, now)
	if err := store.FailStep(ctx, "run-drain", dA.StepID, "w1", dA.FenceToken, "drain-boom", nil, true, now.Add(time.Second)); err != nil {
		t.Fatalf("FailStep drain a: %v", err)
	}
	if err := store.CompleteStep(ctx, "run-drain", dB.StepID, "w2", dB.FenceToken, json.RawMessage(`{"ok":1}`), now.Add(2*time.Second)); err != nil {
		t.Fatalf("CompleteStep drain b: %v", err)
	}
	drainRun, err := store.GetRun(ctx, "run-drain")
	if err != nil {
		t.Fatalf("GetRun drain: %v", err)
	}
	if drainRun.Status != WorkflowStatusFailed || drainRun.ErrMsg != "drain-boom" {
		t.Fatalf("unexpected drainRun: status=%s err=%q", drainRun.Status, drainRun.ErrMsg)
	}
}
