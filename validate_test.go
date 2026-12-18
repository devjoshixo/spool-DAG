package spool_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"spool"
)

func noopHandler(_ context.Context, _ json.RawMessage) (json.RawMessage, error) {
	return nil, nil
}

func TestValidate_Errors(t *testing.T) {
	t.Parallel()

	handlers := map[string]spool.Handler{
		"a": noopHandler,
		"b": noopHandler,
		"c": noopHandler,
	}

	tests := []struct {
		name     string
		workflow spool.Workflow
		handlers map[string]spool.Handler
		wantErr  error
	}{
		{
			name:     "empty workflow id",
			workflow: spool.Workflow{ID: "", Steps: []spool.Step{{ID: "s1", Handler: "a"}}},
			handlers: handlers,
			wantErr:  spool.ErrInvalidWorkflow,
		},
		{
			name:     "no steps",
			workflow: spool.Workflow{ID: "wf-1", Steps: nil},
			handlers: handlers,
			wantErr:  spool.ErrInvalidWorkflow,
		},
		{
			name:     "empty step id",
			workflow: spool.Workflow{ID: "wf-1", Steps: []spool.Step{{ID: "", Handler: "a"}}},
			handlers: handlers,
			wantErr:  spool.ErrInvalidWorkflow,
		},
		{
			name:     "empty step handler",
			workflow: spool.Workflow{ID: "wf-1", Steps: []spool.Step{{ID: "s1", Handler: ""}}},
			handlers: handlers,
			wantErr:  spool.ErrInvalidWorkflow,
		},
		{
			name: "duplicate step id",
			workflow: spool.Workflow{
				ID: "wf-1",
				Steps: []spool.Step{
					{ID: "s1", Handler: "a"},
					{ID: "s1", Handler: "b"},
				},
			},
			handlers: handlers,
			wantErr:  spool.ErrInvalidWorkflow,
		},
		{
			name:     "unregistered handler",
			workflow: spool.Workflow{ID: "wf-1", Steps: []spool.Step{{ID: "s1", Handler: "missing"}}},
			handlers: handlers,
			wantErr:  spool.ErrUnknownHandler,
		},
		{
			name:     "nil handler registry",
			workflow: spool.Workflow{ID: "wf-1", Steps: []spool.Step{{ID: "s1", Handler: "a"}}},
			handlers: nil,
			wantErr:  spool.ErrUnknownHandler,
		},
		{
			name: "empty dependency entry",
			workflow: spool.Workflow{
				ID:    "wf-1",
				Steps: []spool.Step{{ID: "s1", Handler: "a", DependsOn: []string{""}}},
			},
			handlers: handlers,
			wantErr:  spool.ErrInvalidWorkflow,
		},
		{
			name: "duplicate dependency entry",
			workflow: spool.Workflow{
				ID: "wf-1",
				Steps: []spool.Step{
					{ID: "s1", Handler: "a"},
					{ID: "s2", Handler: "b", DependsOn: []string{"s1", "s1"}},
				},
			},
			handlers: handlers,
			wantErr:  spool.ErrInvalidWorkflow,
		},
		{
			name: "missing dependency target",
			workflow: spool.Workflow{
				ID:    "wf-1",
				Steps: []spool.Step{{ID: "s1", Handler: "a", DependsOn: []string{"ghost"}}},
			},
			handlers: handlers,
			wantErr:  spool.ErrMissingDependency,
		},
		{
			name: "self dependency",
			workflow: spool.Workflow{
				ID:    "wf-1",
				Steps: []spool.Step{{ID: "s1", Handler: "a", DependsOn: []string{"s1"}}},
			},
			handlers: handlers,
			wantErr:  spool.ErrCycleDetected,
		},
		{
			name: "two node cycle",
			workflow: spool.Workflow{
				ID: "wf-1",
				Steps: []spool.Step{
					{ID: "s1", Handler: "a", DependsOn: []string{"s2"}},
					{ID: "s2", Handler: "b", DependsOn: []string{"s1"}},
				},
			},
			handlers: handlers,
			wantErr:  spool.ErrCycleDetected,
		},
		{
			name: "root feeding into cycle",
			workflow: spool.Workflow{
				ID: "wf-1",
				Steps: []spool.Step{
					{ID: "s1", Handler: "a"},
					{ID: "s2", Handler: "b", DependsOn: []string{"s1", "s3"}},
					{ID: "s3", Handler: "c", DependsOn: []string{"s2"}},
				},
			},
			handlers: handlers,
			wantErr:  spool.ErrCycleDetected,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			plan, err := spool.Validate(tc.workflow, tc.handlers)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Validate() error = %v, want %v", err, tc.wantErr)
			}
			if plan != nil {
				t.Fatalf("Validate() returned non-nil plan on error: %+v", plan)
			}
		})
	}
}

func TestValidate_ValidGraphs(t *testing.T) {
	t.Parallel()

	handlers := map[string]spool.Handler{
		"charge":  noopHandler,
		"reserve": noopHandler,
		"email":   noopHandler,
		"ship":    noopHandler,
	}

	t.Run("out-of-order linear chain", func(t *testing.T) {
		t.Parallel()
		wf := spool.Workflow{
			ID: "linear",
			Steps: []spool.Step{
				{ID: "ship", Handler: "ship", DependsOn: []string{"reserve"}},
				{ID: "reserve", Handler: "reserve", DependsOn: []string{"charge"}},
				{ID: "charge", Handler: "charge"},
			},
		}

		plan, err := spool.Validate(wf, handlers)
		if err != nil {
			t.Fatalf("Validate() unexpected error: %v", err)
		}

		wantOrder := []string{"charge", "reserve", "ship"}
		if !slices.Equal(plan.Order, wantOrder) {
			t.Fatalf("plan.Order = %v, want %v", plan.Order, wantOrder)
		}
		if plan.InDegree["charge"] != 0 || plan.InDegree["reserve"] != 1 || plan.InDegree["ship"] != 1 {
			t.Fatalf("unexpected InDegree: %+v", plan.InDegree)
		}
	})

	t.Run("diamond DAG preserves metadata", func(t *testing.T) {
		t.Parallel()
		wf := spool.Workflow{
			ID:          "checkout",
			DrainOnFail: true,
			Steps: []spool.Step{
				{ID: "charge", Handler: "charge"},
				{ID: "reserve", Handler: "reserve", DependsOn: []string{"charge"}},
				{ID: "email", Handler: "email", DependsOn: []string{"charge"}},
				{ID: "ship", Handler: "ship", DependsOn: []string{"reserve", "email"}},
			},
		}

		plan, err := spool.Validate(wf, handlers)
		if err != nil {
			t.Fatalf("Validate() unexpected error: %v", err)
		}

		if !plan.DrainOnFail {
			t.Fatalf("plan.DrainOnFail = false, want true")
		}
		if len(plan.Order) != 4 || plan.Order[0] != "charge" || plan.Order[3] != "ship" {
			t.Fatalf("unexpected topological order: %v", plan.Order)
		}
		if plan.InDegree["ship"] != 2 {
			t.Fatalf("plan.InDegree[ship] = %d, want 2", plan.InDegree["ship"])
		}
		if !slices.Equal(plan.Dependents["charge"], []string{"reserve", "email"}) {
			t.Fatalf("plan.Dependents[charge] = %v, want [reserve email]", plan.Dependents["charge"])
		}
	})
}
