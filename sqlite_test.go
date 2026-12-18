package spool_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"spool"
)

func openTestSQLite(t *testing.T) (*spool.SQLiteStore, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "spool.db")
	st, err := spool.OpenSQLite(path)
	if err != nil {
		t.Fatalf("OpenSQLite(%q) error = %v", path, err)
	}
	t.Cleanup(func() {
		if err := st.Close(); err != nil {
			t.Errorf("Close() error = %v", err)
		}
	})
	return st, path
}

func TestSQLiteStore_CreateLoadAndDuplicate(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st, _ := openTestSQLite(t)

	if _, err := st.LoadWorkflow(ctx, "missing"); !errors.Is(err, spool.ErrWorkflowNotFound) {
		t.Fatalf("LoadWorkflow(missing) error = %v, want ErrWorkflowNotFound", err)
	}

	now := time.Now().UTC().Truncate(time.Microsecond)
	wf := spool.Workflow{
		ID: "wf-1",
		Steps: []spool.Step{
			{ID: "charge", Handler: "charge_card", Input: json.RawMessage(`{"amt":100}`)},
			{ID: "ship", Handler: "ship_order", DependsOn: []string{"charge"}},
		},
	}
	steps := []spool.StepRecord{
		{StepID: "charge", Handler: "charge_card", Status: spool.StepStatusNotStarted, Input: wf.Steps[0].Input},
		{StepID: "ship", Handler: "ship_order", Status: spool.StepStatusNotStarted},
	}

	if err := st.CreateWorkflow(ctx, wf, steps, now); err != nil {
		t.Fatalf("CreateWorkflow() error = %v", err)
	}
	if err := st.CreateWorkflow(ctx, wf, steps, now); !errors.Is(err, spool.ErrWorkflowExists) {
		t.Fatalf("duplicate CreateWorkflow() error = %v, want ErrWorkflowExists", err)
	}

	got, err := st.LoadWorkflow(ctx, "wf-1")
	if err != nil {
		t.Fatalf("LoadWorkflow() error = %v", err)
	}
	if got.Status != spool.WorkflowStatusRunning || len(got.Steps) != 2 {
		t.Fatalf("unexpected Loaded workflow: %+v", got)
	}
	if string(got.Steps["charge"].Input) != `{"amt":100}` {
		t.Fatalf("charge input = %q, want {\"amt\":100}", got.Steps["charge"].Input)
	}
}

func TestSQLiteStore_UpdateCompleteAndReopen(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st, path := openTestSQLite(t)

	t0 := time.Now().UTC()
	wf1 := spool.Workflow{ID: "wf-running", Steps: []spool.Step{{ID: "s1", Handler: "h1"}}}
	wf2 := spool.Workflow{ID: "wf-done", Steps: []spool.Step{{ID: "s1", Handler: "h1"}}}

	if err := st.CreateWorkflow(ctx, wf1, []spool.StepRecord{{StepID: "s1", Handler: "h1", Status: spool.StepStatusNotStarted}}, t0); err != nil {
		t.Fatalf("CreateWorkflow(wf1) error = %v", err)
	}
	if err := st.CreateWorkflow(ctx, wf2, []spool.StepRecord{{StepID: "s1", Handler: "h1", Status: spool.StepStatusNotStarted}}, t0.Add(time.Second)); err != nil {
		t.Fatalf("CreateWorkflow(wf2) error = %v", err)
	}

	if err := st.UpdateStep(ctx, "wf-done", spool.StepRecord{
		StepID:     "s1",
		Handler:    "h1",
		Status:     spool.StepStatusCompleted,
		Attempt:    1,
		Output:     json.RawMessage(`{"ok":true}`),
		StartedAt:  t0,
		FinishedAt: t0.Add(10 * time.Millisecond),
	}); err != nil {
		t.Fatalf("UpdateStep() error = %v", err)
	}
	if err := st.CompleteWorkflow(ctx, "wf-done", spool.WorkflowStatusCompleted, t0.Add(20*time.Millisecond)); err != nil {
		t.Fatalf("CompleteWorkflow() error = %v", err)
	}

	if err := st.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	reopened, err := spool.OpenSQLite(path)
	if err != nil {
		t.Fatalf("reopen OpenSQLite() error = %v", err)
	}
	defer func() { _ = reopened.Close() }()

	running, err := reopened.ListRunningWorkflows(ctx)
	if err != nil {
		t.Fatalf("ListRunningWorkflows() error = %v", err)
	}
	if !slices.Equal(running, []string{"wf-running"}) {
		t.Fatalf("running = %v, want [wf-running]", running)
	}

	loadedDone, err := reopened.LoadWorkflow(ctx, "wf-done")
	if err != nil {
		t.Fatalf("LoadWorkflow(wf-done) error = %v", err)
	}
	if loadedDone.Status != spool.WorkflowStatusCompleted || string(loadedDone.Steps["s1"].Output) != `{"ok":true}` {
		t.Fatalf("unexpected persisted wf-done: %+v", loadedDone)
	}
}

func TestSQLiteStore_DLQ(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st, _ := openTestSQLite(t)

	now := time.Now().UTC()
	entry := spool.DLQEntry{
		WorkflowID: "wf-1",
		StepID:     "charge",
		Handler:    "charge_card",
		Input:      json.RawMessage(`{"amt":500}`),
		LastError:  "insufficient balance",
		Attempts:   3,
		FailedAt:   now,
	}
	if err := st.PushDLQ(ctx, entry); err != nil {
		t.Fatalf("PushDLQ() error = %v", err)
	}

	entries, err := st.ListDLQ(ctx)
	if err != nil {
		t.Fatalf("ListDLQ() error = %v", err)
	}
	if len(entries) != 1 || entries[0].StepID != "charge" || entries[0].Attempts != 3 || entries[0].LastError != "insufficient balance" {
		t.Fatalf("unexpected DLQ entries: %+v", entries)
	}
}
