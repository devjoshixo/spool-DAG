package spool

import (
	"errors"
	"fmt"
)

var (
	// ErrInvalidWorkflow indicates a malformed workflow or step definition.
	ErrInvalidWorkflow = errors.New("invalid workflow")
	// ErrUnknownHandler indicates a step references an unregistered handler.
	ErrUnknownHandler = errors.New("unknown handler")
	// ErrMissingDependency indicates a step depends on a nonexistent step ID.
	ErrMissingDependency = errors.New("missing dependency")
	// ErrCycleDetected indicates the workflow graph contains a cycle.
	ErrCycleDetected = errors.New("cycle detected")
)

// Validate checks wf against handlers and compiles a topological execution Plan.
func Validate(wf Workflow, handlers map[string]Handler) (*Plan, error) {
	if wf.ID == "" {
		return nil, fmt.Errorf("workflow id is empty: %w", ErrInvalidWorkflow)
	}
	if len(wf.Steps) == 0 {
		return nil, fmt.Errorf("workflow %q has no steps: %w", wf.ID, ErrInvalidWorkflow)
	}

	steps := make(map[string]Step, len(wf.Steps))
	inDegree := make(map[string]int, len(wf.Steps))
	dependents := make(map[string][]string, len(wf.Steps))

	for _, step := range wf.Steps {
		if step.ID == "" {
			return nil, fmt.Errorf("step id is empty: %w", ErrInvalidWorkflow)
		}
		if step.Handler == "" {
			return nil, fmt.Errorf("step %q handler is empty: %w", step.ID, ErrInvalidWorkflow)
		}
		if _, exists := steps[step.ID]; exists {
			return nil, fmt.Errorf("duplicate step id %q: %w", step.ID, ErrInvalidWorkflow)
		}
		if _, ok := handlers[step.Handler]; !ok {
			return nil, fmt.Errorf("step %q handler %q: %w", step.ID, step.Handler, ErrUnknownHandler)
		}
		steps[step.ID] = step
		inDegree[step.ID] = 0
	}

	for _, step := range wf.Steps {
		seenDeps := make(map[string]struct{}, len(step.DependsOn))
		for _, dep := range step.DependsOn {
			if dep == "" {
				return nil, fmt.Errorf("step %q has empty dependency: %w", step.ID, ErrInvalidWorkflow)
			}
			if _, dup := seenDeps[dep]; dup {
				return nil, fmt.Errorf("step %q has duplicate dependency %q: %w", step.ID, dep, ErrInvalidWorkflow)
			}
			seenDeps[dep] = struct{}{}

			if dep == step.ID {
				return nil, fmt.Errorf("step %q depends on itself: %w", step.ID, ErrCycleDetected)
			}
			if _, exists := steps[dep]; !exists {
				return nil, fmt.Errorf("step %q depends on %q: %w", step.ID, dep, ErrMissingDependency)
			}

			inDegree[step.ID]++
			dependents[dep] = append(dependents[dep], step.ID)
		}
	}

	order, err := topoSort(wf.ID, wf.Steps, inDegree, dependents)
	if err != nil {
		return nil, err
	}

	return &Plan{
		WorkflowID:  wf.ID,
		Steps:       steps,
		InDegree:    inDegree,
		Dependents:  dependents,
		Order:       order,
		DrainOnFail: wf.DrainOnFail,
	}, nil
}

func topoSort(workflowID string, steps []Step, inDegree map[string]int, dependents map[string][]string) ([]string, error) {
	deg := make(map[string]int, len(inDegree))
	queue := make([]string, 0, len(steps))
	for _, step := range steps {
		d := inDegree[step.ID]
		deg[step.ID] = d
		if d == 0 {
			queue = append(queue, step.ID)
		}
	}

	order := make([]string, 0, len(steps))
	for len(queue) > 0 {
		curr := queue[0]
		queue = queue[1:]
		order = append(order, curr)

		for _, next := range dependents[curr] {
			deg[next]--
			if deg[next] == 0 {
				queue = append(queue, next)
			}
		}
	}

	if len(order) != len(steps) {
		return nil, fmt.Errorf("workflow %q: %w", workflowID, ErrCycleDetected)
	}
	return order, nil
}
