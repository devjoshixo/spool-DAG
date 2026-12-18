package spool

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// WorkerConfig configures a distributed Worker pool and optional lease reaper.
type WorkerConfig struct {
	WorkerID          string
	Concurrency       int
	PollInterval      time.Duration
	LeaseTTL          time.Duration
	HeartbeatInterval time.Duration
	ReaperInterval    time.Duration
	DisableReaper     bool
}

// Worker polls Store for ready DAG steps, executes handlers under fenced leases,
// renews leases via heartbeats, and optionally reaps expired leases.
type Worker struct {
	engine *Engine
	cfg    WorkerConfig
}

// NewWorker creates a Worker pool bound to engine and its Store.
func NewWorker(engine *Engine, cfg WorkerConfig) *Worker {
	if cfg.WorkerID == "" {
		cfg.WorkerID = newUUID()
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 4
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 50 * time.Millisecond
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = 30 * time.Second
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = cfg.LeaseTTL / 3
		if cfg.HeartbeatInterval <= 0 {
			cfg.HeartbeatInterval = 10 * time.Millisecond
		}
	}
	if cfg.ReaperInterval <= 0 {
		cfg.ReaperInterval = cfg.LeaseTTL / 3
		if cfg.ReaperInterval <= 0 {
			cfg.ReaperInterval = 10 * time.Millisecond
		}
	}
	return &Worker{
		engine: engine,
		cfg:    cfg,
	}
}

// Run starts the worker goroutines and optional reaper until ctx is cancelled, then drains in-flight steps.
func (w *Worker) Run(ctx context.Context) error {
	if w.engine == nil || w.engine.store == nil {
		return ErrNoStore
	}

	var wg sync.WaitGroup
	for i := 0; i < w.cfg.Concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.pollLoop(ctx)
		}()
	}

	if !w.cfg.DisableReaper {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.reapLoop(ctx)
		}()
	}

	wg.Wait()
	return nil
}

func (w *Worker) pollLoop(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		claimed, err := w.engine.store.ClaimStep(ctx, w.cfg.WorkerID, w.cfg.LeaseTTL, time.Now().UTC())
		if err != nil || claimed == nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(w.cfg.PollInterval):
			}
			continue
		}
		w.executeClaimed(ctx, claimed)
	}
}

func (w *Worker) reapLoop(ctx context.Context) {
	ticker := time.NewTicker(w.cfg.ReaperInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_, _ = w.engine.store.ReapExpiredLeases(ctx, time.Now().UTC())
		}
	}
}

func (w *Worker) executeClaimed(ctx context.Context, claimed *ClaimedStep) {
	handler, ok := w.engine.handlerFor(claimed.Handler)
	if !ok {
		_ = w.engine.store.FailStep(
			context.WithoutCancel(ctx),
			claimed.RunID, claimed.StepID, w.cfg.WorkerID, claimed.FenceToken,
			fmt.Sprintf("unknown handler %q", claimed.Handler), nil, true, time.Now().UTC(),
		)
		return
	}

	stepCtx, cancelStep := context.WithCancel(ctx)
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		ticker := time.NewTicker(w.cfg.HeartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-stepCtx.Done():
				return
			case <-ticker.C:
				err := w.engine.store.Heartbeat(
					stepCtx, claimed.RunID, claimed.StepID, w.cfg.WorkerID,
					claimed.FenceToken, w.cfg.LeaseTTL, time.Now().UTC(),
				)
				if errors.Is(err, ErrRunNotRunning) || errors.Is(err, ErrStaleLease) {
					cancelStep()
					return
				}
			}
		}
	}()

	output, execErr := invokeSafely(stepCtx, handler, bytes.Clone(claimed.Input))
	cancelStep()
	<-hbDone

	commitCtx := context.WithoutCancel(ctx)
	now := time.Now().UTC()

	if execErr == nil {
		_ = w.engine.store.CompleteStep(
			commitCtx, claimed.RunID, claimed.StepID, w.cfg.WorkerID,
			claimed.FenceToken, bytes.Clone(output), now,
		)
		return
	}

	permanent := IsNonRetryable(execErr)
	var retryAt *time.Time
	if !permanent && claimed.Attempt < claimed.MaxAttempts {
		policy := w.engine.resolveRetryPolicy(claimed.Retry, RetryPolicy{})
		t := now.Add(computeRetryDelay(claimed.Attempt, policy))
		retryAt = &t
	}

	_ = w.engine.store.FailStep(
		commitCtx, claimed.RunID, claimed.StepID, w.cfg.WorkerID,
		claimed.FenceToken, execErr.Error(), retryAt, permanent, now,
	)
}
