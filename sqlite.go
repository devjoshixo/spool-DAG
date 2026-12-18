package spool

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	_ "modernc.org/sqlite"
)

const sqliteSchema = `
CREATE TABLE IF NOT EXISTS workflows (
	id TEXT PRIMARY KEY,
	definition_json BLOB NOT NULL,
	dependents_json BLOB NOT NULL,
	drain_on_fail INTEGER NOT NULL DEFAULT 0,
	created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS runs (
	id TEXT PRIMARY KEY,
	workflow_id TEXT NOT NULL,
	status TEXT NOT NULL,
	drain_on_fail INTEGER NOT NULL DEFAULT 0,
	input_json BLOB,
	err_msg TEXT NOT NULL DEFAULT '',
	created_at INTEGER NOT NULL,
	completed_at INTEGER,
	FOREIGN KEY (workflow_id) REFERENCES workflows(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS steps (
	run_id TEXT NOT NULL,
	step_id TEXT NOT NULL,
	handler TEXT NOT NULL,
	status TEXT NOT NULL,
	pending_deps INTEGER NOT NULL,
	depends_on_json BLOB NOT NULL,
	dependents_json BLOB NOT NULL,
	input_json BLOB,
	output_json BLOB,
	err_msg TEXT NOT NULL DEFAULT '',
	attempts INTEGER NOT NULL DEFAULT 0,
	max_attempts INTEGER NOT NULL DEFAULT 1,
	next_retry_at INTEGER,
	lease_owner TEXT NOT NULL DEFAULT '',
	lease_expires_at INTEGER,
	fence_token INTEGER NOT NULL DEFAULT 0,
	started_at INTEGER,
	finished_at INTEGER,
	PRIMARY KEY (run_id, step_id),
	FOREIGN KEY (run_id) REFERENCES runs(id) ON DELETE CASCADE
);

CREATE INDEX IF NOT EXISTS idx_steps_ready
	ON steps (status, pending_deps, next_retry_at);

CREATE INDEX IF NOT EXISTS idx_steps_lease
	ON steps (status, lease_expires_at);

CREATE TABLE IF NOT EXISTS dlq (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	run_id TEXT NOT NULL,
	step_id TEXT NOT NULL,
	handler TEXT NOT NULL,
	input_json BLOB,
	last_error TEXT NOT NULL,
	attempts INTEGER NOT NULL,
	failed_at INTEGER NOT NULL
);
`

// SQLiteStore persists workflow templates, runs, and step leases in SQLite.
type SQLiteStore struct {
	db *sql.DB
}

// OpenSQLite opens (or creates) a SQLite database at path and initializes the M3 schema.
func OpenSQLite(path string) (*SQLiteStore, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open sqlite %q: %w", path, err)
	}
	// SQLite allows one writer at a time; capping open connections prevents intra-process SQLITE_BUSY.
	db.SetMaxOpenConns(1)

	ctx := context.Background()
	for _, pragma := range []string{
		"PRAGMA busy_timeout=5000;",
		"PRAGMA journal_mode=WAL;",
		"PRAGMA foreign_keys=ON;",
	} {
		if _, err := db.ExecContext(ctx, pragma); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("apply %s: %w", pragma, err)
		}
	}

	if _, err := db.ExecContext(ctx, sqliteSchema); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("init sqlite schema: %w", err)
	}

	return &SQLiteStore{db: db}, nil
}

// Close closes the underlying SQLite connection.
func (s *SQLiteStore) Close() error {
	return s.db.Close()
}

// withImmediateTx acquires a RESERVED write lock upfront so multi-process WAL writers honor busy_timeout instead of failing lock upgrades.
func (s *SQLiteStore) withImmediateTx(ctx context.Context, fn func(conn *sql.Conn) error) error {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("acquire sqlite conn: %w", err)
	}
	defer func() { _ = conn.Close() }()

	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return fmt.Errorf("begin immediate tx: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(context.Background(), "ROLLBACK")
		}
	}()

	if err := fn(conn); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		return fmt.Errorf("commit immediate tx: %w", err)
	}
	committed = true
	return nil
}

// CreateWorkflow persists a validated workflow template.
func (s *SQLiteStore) CreateWorkflow(ctx context.Context, tpl WorkflowTemplate) error {
	defJSON, err := json.Marshal(tpl.Workflow)
	if err != nil {
		return fmt.Errorf("marshal workflow %q: %w", tpl.ID, err)
	}
	depsJSON, err := json.Marshal(tpl.Dependents)
	if err != nil {
		return fmt.Errorf("marshal dependents %q: %w", tpl.ID, err)
	}

	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		var existing string
		err := conn.QueryRowContext(ctx, `SELECT id FROM workflows WHERE id = ?`, tpl.ID).Scan(&existing)
		if err == nil {
			return fmt.Errorf("workflow %q: %w", tpl.ID, ErrWorkflowExists)
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("check workflow %q existence: %w", tpl.ID, err)
		}

		if _, err := conn.ExecContext(ctx,
			`INSERT INTO workflows (id, definition_json, dependents_json, drain_on_fail, created_at)
			 VALUES (?, ?, ?, ?, ?)`,
			tpl.ID, defJSON, depsJSON, boolToInt(tpl.Workflow.DrainOnFail), tpl.CreatedAt.UTC().UnixNano(),
		); err != nil {
			return fmt.Errorf("insert workflow %q: %w", tpl.ID, err)
		}
		return nil
	})
}

// GetWorkflow loads a persisted workflow template by ID.
func (s *SQLiteStore) GetWorkflow(ctx context.Context, workflowID string) (*WorkflowTemplate, error) {
	var defJSON, depsJSON []byte
	var drainInt int
	var createdNano int64

	err := s.db.QueryRowContext(ctx,
		`SELECT definition_json, dependents_json, drain_on_fail, created_at
		 FROM workflows WHERE id = ?`,
		workflowID,
	).Scan(&defJSON, &depsJSON, &drainInt, &createdNano)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("workflow %q: %w", workflowID, ErrWorkflowNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("load workflow %q: %w", workflowID, err)
	}

	var wf Workflow
	if err := json.Unmarshal(defJSON, &wf); err != nil {
		return nil, fmt.Errorf("unmarshal workflow %q: %w", workflowID, err)
	}
	var deps map[string][]string
	if err := json.Unmarshal(depsJSON, &deps); err != nil {
		return nil, fmt.Errorf("unmarshal dependents %q: %w", workflowID, err)
	}

	return &WorkflowTemplate{
		ID:         workflowID,
		Workflow:   wf,
		Dependents: deps,
		CreatedAt:  time.Unix(0, createdNano).UTC(),
	}, nil
}

// CreateRun atomically inserts a new run and all of its initial step rows.
func (s *SQLiteStore) CreateRun(ctx context.Context, run RunRecord, steps []StepRecord) error {
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if _, err := conn.ExecContext(ctx,
			`INSERT INTO runs (id, workflow_id, status, drain_on_fail, input_json, err_msg, created_at)
			 VALUES (?, ?, ?, ?, ?, ?, ?)`,
			run.RunID, run.WorkflowID, string(run.Status), boolToInt(run.DrainOnFail),
			nullableBytes(run.Input), run.ErrMsg, run.CreatedAt.UTC().UnixNano(),
		); err != nil {
			return fmt.Errorf("insert run %q: %w", run.RunID, err)
		}

		stmt, err := conn.PrepareContext(ctx,
			`INSERT INTO steps (
				run_id, step_id, handler, status, pending_deps, depends_on_json, dependents_json,
				input_json, output_json, err_msg, attempts, max_attempts, next_retry_at,
				lease_owner, lease_expires_at, fence_token, started_at, finished_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		)
		if err != nil {
			return fmt.Errorf("prepare insert step: %w", err)
		}
		defer func() { _ = stmt.Close() }()

		for _, st := range steps {
			dependsOnJSON, err := json.Marshal(st.DependsOn)
			if err != nil {
				return fmt.Errorf("marshal depends_on %q: %w", st.StepID, err)
			}
			dependentsJSON, err := json.Marshal(st.Dependents)
			if err != nil {
				return fmt.Errorf("marshal dependents %q: %w", st.StepID, err)
			}
			maxAttempts := st.MaxAttempts
			if maxAttempts <= 0 {
				maxAttempts = 1
			}
			if _, err := stmt.ExecContext(ctx,
				run.RunID, st.StepID, st.Handler, string(st.Status), st.PendingDeps,
				dependsOnJSON, dependentsJSON,
				nullableBytes(st.Input), nullableBytes(st.Output), st.ErrMsg,
				st.Attempt, maxAttempts, nullableTimeNano(st.NextRetryAt),
				st.LeaseOwner, nullableTimeNano(st.LeaseExpiresAt), st.FenceToken,
				nullableTimeNano(st.StartedAt), nullableTimeNano(st.FinishedAt),
			); err != nil {
				return fmt.Errorf("insert step %q/%q: %w", run.RunID, st.StepID, err)
			}
		}
		return nil
	})
}

// GetRun loads a consistent snapshot of a run record and all of its steps by RunID.
func (s *SQLiteStore) GetRun(ctx context.Context, runID string) (*RunRecord, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("begin read run %q: %w", runID, err)
	}
	defer func() { _ = tx.Rollback() }()

	var run RunRecord
	var status string
	var drainInt int
	var inputBytes []byte
	var createdNano int64
	var completedNano sql.NullInt64

	err = tx.QueryRowContext(ctx,
		`SELECT id, workflow_id, status, drain_on_fail, input_json, err_msg, created_at, completed_at
		 FROM runs WHERE id = ?`,
		runID,
	).Scan(&run.RunID, &run.WorkflowID, &status, &drainInt, &inputBytes, &run.ErrMsg, &createdNano, &completedNano)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("run %q: %w", runID, ErrRunNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("load run %q: %w", runID, err)
	}

	run.Status = WorkflowStatus(status)
	run.DrainOnFail = drainInt != 0
	run.Input = bytes.Clone(inputBytes)
	run.CreatedAt = time.Unix(0, createdNano).UTC()
	run.CompletedAt = parseNullNano(completedNano)
	run.Steps = make(map[string]StepRecord)

	rows, err := tx.QueryContext(ctx,
		`SELECT step_id, handler, status, pending_deps, depends_on_json, dependents_json,
		        input_json, output_json, err_msg, attempts, max_attempts, next_retry_at,
		        lease_owner, lease_expires_at, fence_token, started_at, finished_at
		 FROM steps WHERE run_id = ?`,
		runID,
	)
	if err != nil {
		return nil, fmt.Errorf("query steps for run %q: %w", runID, err)
	}
	defer func() { _ = rows.Close() }()

	for rows.Next() {
		rec, err := scanStepRecord(runID, rows)
		if err != nil {
			return nil, fmt.Errorf("scan step for run %q: %w", runID, err)
		}
		run.Steps[rec.StepID] = rec
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate steps for run %q: %w", runID, err)
	}
	return &run, nil
}

// ListRuns returns run summaries for a given workflowID, ordered newest first.
func (s *SQLiteStore) ListRuns(ctx context.Context, workflowID string) ([]RunRecord, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, workflow_id, status, drain_on_fail, input_json, err_msg, created_at, completed_at
		 FROM runs WHERE workflow_id = ? ORDER BY created_at DESC`,
		workflowID,
	)
	if err != nil {
		return nil, fmt.Errorf("list runs for workflow %q: %w", workflowID, err)
	}
	defer func() { _ = rows.Close() }()

	var out []RunRecord
	for rows.Next() {
		var run RunRecord
		var status string
		var drainInt int
		var inputBytes []byte
		var createdNano int64
		var completedNano sql.NullInt64
		if err := rows.Scan(&run.RunID, &run.WorkflowID, &status, &drainInt, &inputBytes, &run.ErrMsg, &createdNano, &completedNano); err != nil {
			return nil, fmt.Errorf("scan run: %w", err)
		}
		run.Status = WorkflowStatus(status)
		run.DrainOnFail = drainInt != 0
		run.Input = bytes.Clone(inputBytes)
		run.CreatedAt = time.Unix(0, createdNano).UTC()
		run.CompletedAt = parseNullNano(completedNano)
		out = append(out, run)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate runs: %w", err)
	}
	return out, nil
}

// ClaimStep atomically claims one ready step across any running workflow run.
// Returns (nil, nil) if no step is currently claimable.
func (s *SQLiteStore) ClaimStep(ctx context.Context, workerID string, leaseTTL time.Duration, now time.Time) (*ClaimedStep, error) {
	nowNano := now.UTC().UnixNano()
	leaseExpNano := now.UTC().Add(leaseTTL).UnixNano()

	var claimed *ClaimedStep
	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		var runID, workflowID, stepID, handler string
		var drainInt, attempts, maxAttempts int
		var fenceToken int64
		var dependsOnJSON, stepInput, runInput, defJSON []byte

		err := conn.QueryRowContext(ctx,
			`SELECT s.run_id, r.workflow_id, s.step_id, s.handler, r.drain_on_fail,
			        s.attempts, s.max_attempts, s.fence_token, s.depends_on_json,
			        s.input_json, r.input_json, w.definition_json
			 FROM steps s
			 JOIN runs r ON r.id = s.run_id
			 JOIN workflows w ON w.id = r.workflow_id
			 WHERE r.status = ?
			   AND s.status = ?
			   AND s.pending_deps = 0
			   AND (s.next_retry_at IS NULL OR s.next_retry_at <= ?)
			 ORDER BY r.created_at ASC, s.step_id ASC
			 LIMIT 1`,
			string(WorkflowStatusRunning), string(StepStatusNotStarted), nowNano,
		).Scan(
			&runID, &workflowID, &stepID, &handler, &drainInt,
			&attempts, &maxAttempts, &fenceToken, &dependsOnJSON,
			&stepInput, &runInput, &defJSON,
		)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("query claimable step: %w", err)
		}

		newAttempt := attempts + 1
		newFence := fenceToken + 1

		res, err := conn.ExecContext(ctx,
			`UPDATE steps
			 SET status = ?, attempts = ?, fence_token = ?, lease_owner = ?,
			     lease_expires_at = ?, next_retry_at = NULL,
			     started_at = COALESCE(started_at, ?)
			 WHERE run_id = ? AND step_id = ? AND status = ? AND fence_token = ?`,
			string(StepStatusRunning), newAttempt, newFence, workerID,
			leaseExpNano, nowNano,
			runID, stepID, string(StepStatusNotStarted), fenceToken,
		)
		if err != nil {
			return fmt.Errorf("claim step %q/%q: %w", runID, stepID, err)
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("check claimed rows: %w", err)
		}
		if affected == 0 {
			return nil
		}

		var dependsOn []string
		if err := json.Unmarshal(dependsOnJSON, &dependsOn); err != nil {
			return fmt.Errorf("unmarshal depends_on: %w", err)
		}

		resolvedInput, err := resolveClaimedInput(ctx, conn, runID, stepInput, runInput, dependsOn)
		if err != nil {
			return err
		}

		var wf Workflow
		if err := json.Unmarshal(defJSON, &wf); err != nil {
			return fmt.Errorf("unmarshal workflow def: %w", err)
		}
		retryPolicy := wf.Retry
		for _, st := range wf.Steps {
			if st.ID == stepID {
				if st.Retry.MaxAttempts > 0 || st.Retry.BaseBackoff > 0 || st.Retry.MaxBackoff > 0 {
					retryPolicy = st.Retry
				}
				break
			}
		}

		claimed = &ClaimedStep{
			RunID:       runID,
			WorkflowID:  workflowID,
			StepID:      stepID,
			Handler:     handler,
			Input:       resolvedInput,
			Attempt:     newAttempt,
			MaxAttempts: maxAttempts,
			FenceToken:  newFence,
			DrainOnFail: drainInt != 0,
			Retry:       retryPolicy,
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return claimed, nil
}

type fencedStepState struct {
	handler     string
	attempts    int
	maxAttempts int
	drainOnFail bool
	inputBytes  []byte
	depsJSON    []byte
}

// verifyFencedStep enforces ownership (ErrStaleLease) before run-liveness (ErrRunNotRunning)
// so stale workers never misread a terminated run as a valid lease.
func verifyFencedStep(ctx context.Context, conn *sql.Conn, runID, stepID, workerID string, fenceToken int64) (fencedStepState, error) {
	var st fencedStepState
	var stepStatus, leaseOwner, runStatus string
	var storedFence int64
	var drainInt int

	err := conn.QueryRowContext(ctx,
		`SELECT s.status, s.lease_owner, s.fence_token, r.status,
		        s.handler, s.attempts, s.max_attempts, r.drain_on_fail, s.input_json, s.dependents_json
		 FROM steps s
		 JOIN runs r ON r.id = s.run_id
		 WHERE s.run_id = ? AND s.step_id = ?`,
		runID, stepID,
	).Scan(
		&stepStatus, &leaseOwner, &storedFence, &runStatus,
		&st.handler, &st.attempts, &st.maxAttempts, &drainInt, &st.inputBytes, &st.depsJSON,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return fencedStepState{}, fmt.Errorf("%q/%q: %w", runID, stepID, ErrStaleLease)
	}
	if err != nil {
		return fencedStepState{}, fmt.Errorf("verify step %q/%q: %w", runID, stepID, err)
	}
	if leaseOwner != workerID || storedFence != fenceToken {
		return fencedStepState{}, fmt.Errorf("%q/%q: %w", runID, stepID, ErrStaleLease)
	}
	if WorkflowStatus(runStatus) != WorkflowStatusRunning {
		return fencedStepState{}, fmt.Errorf("run %q status=%s: %w", runID, runStatus, ErrRunNotRunning)
	}
	if StepStatus(stepStatus) != StepStatusRunning {
		return fencedStepState{}, fmt.Errorf("%q/%q status=%s: %w", runID, stepID, stepStatus, ErrStaleLease)
	}
	st.drainOnFail = drainInt != 0
	return st, nil
}

// Heartbeat extends the lease for a running step if workerID and fenceToken still own it.
func (s *SQLiteStore) Heartbeat(ctx context.Context, runID, stepID, workerID string, fenceToken int64, leaseTTL time.Duration, now time.Time) error {
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		if _, err := verifyFencedStep(ctx, conn, runID, stepID, workerID, fenceToken); err != nil {
			return err
		}

		leaseExpNano := now.UTC().Add(leaseTTL).UnixNano()
		if _, err := conn.ExecContext(ctx,
			`UPDATE steps SET lease_expires_at = ? WHERE run_id = ? AND step_id = ? AND fence_token = ?`,
			leaseExpNano, runID, stepID, fenceToken,
		); err != nil {
			return fmt.Errorf("update heartbeat %q/%q: %w", runID, stepID, err)
		}
		return nil
	})
}

// CompleteStep marks a step completed if fenced ownership matches, unlocks dependents, and completes the run if done.
func (s *SQLiteStore) CompleteStep(ctx context.Context, runID, stepID, workerID string, fenceToken int64, output json.RawMessage, now time.Time) error {
	nowNano := now.UTC().UnixNano()

	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		st, err := verifyFencedStep(ctx, conn, runID, stepID, workerID, fenceToken)
		if err != nil {
			return err
		}

		if _, err := conn.ExecContext(ctx,
			`UPDATE steps
			 SET status = ?, output_json = ?, err_msg = '', lease_owner = '', lease_expires_at = NULL, finished_at = ?
			 WHERE run_id = ? AND step_id = ? AND fence_token = ?`,
			string(StepStatusCompleted), nullableBytes(output), nowNano,
			runID, stepID, fenceToken,
		); err != nil {
			return fmt.Errorf("update completed step %q/%q: %w", runID, stepID, err)
		}

		var dependents []string
		if err := json.Unmarshal(st.depsJSON, &dependents); err != nil {
			return fmt.Errorf("unmarshal dependents %q/%q: %w", runID, stepID, err)
		}
		for _, depID := range dependents {
			if _, err := conn.ExecContext(ctx,
				`UPDATE steps SET pending_deps = MAX(0, pending_deps - 1) WHERE run_id = ? AND step_id = ?`,
				runID, depID,
			); err != nil {
				return fmt.Errorf("decrement pending_deps %q/%q: %w", runID, depID, err)
			}
		}

		return maybeFinalizeRun(ctx, conn, runID, nowNano)
	})
}

// FailStep records a step failure under fenced ownership, scheduling retry or moving to DLQ.
func (s *SQLiteStore) FailStep(ctx context.Context, runID, stepID, workerID string, fenceToken int64, errMsg string, retryAt *time.Time, permanent bool, now time.Time) error {
	nowNano := now.UTC().UnixNano()

	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		st, err := verifyFencedStep(ctx, conn, runID, stepID, workerID, fenceToken)
		if err != nil {
			return err
		}

		if !permanent && st.attempts < st.maxAttempts {
			retryNano := nowNano
			if retryAt != nil {
				retryNano = retryAt.UTC().UnixNano()
			}
			if _, err := conn.ExecContext(ctx,
				`UPDATE steps
				 SET status = ?, err_msg = ?, next_retry_at = ?, lease_owner = '', lease_expires_at = NULL
				 WHERE run_id = ? AND step_id = ? AND fence_token = ?`,
				string(StepStatusNotStarted), errMsg, retryNano,
				runID, stepID, fenceToken,
			); err != nil {
				return fmt.Errorf("schedule retry %q/%q: %w", runID, stepID, err)
			}
			return nil
		}

		return markStepExhausted(ctx, conn, runID, stepID, st.handler, st.inputBytes, st.depsJSON, errMsg, st.attempts, st.drainOnFail, nowNano)
	})
}

// ReapExpiredLeases finds running steps whose leases have expired on active runs and resets them or moves exhausted ones to DLQ.
func (s *SQLiteStore) ReapExpiredLeases(ctx context.Context, now time.Time) (int, error) {
	nowNano := now.UTC().UnixNano()
	reaped := 0

	err := s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		type expiredRow struct {
			runID       string
			stepID      string
			handler     string
			attempts    int
			maxAttempts int
			fenceToken  int64
			drainOnFail bool
			inputBytes  []byte
			depsJSON    []byte
		}

		rows, err := conn.QueryContext(ctx,
			`SELECT s.run_id, s.step_id, s.handler, s.attempts, s.max_attempts, s.fence_token,
			        r.drain_on_fail, s.input_json, s.dependents_json
			 FROM steps s
			 JOIN runs r ON r.id = s.run_id
			 WHERE r.status = ? AND s.status = ? AND s.lease_expires_at IS NOT NULL AND s.lease_expires_at <= ?`,
			string(WorkflowStatusRunning), string(StepStatusRunning), nowNano,
		)
		if err != nil {
			return fmt.Errorf("query expired leases: %w", err)
		}

		var expired []expiredRow
		for rows.Next() {
			var r expiredRow
			var drainInt int
			if err := rows.Scan(&r.runID, &r.stepID, &r.handler, &r.attempts, &r.maxAttempts, &r.fenceToken, &drainInt, &r.inputBytes, &r.depsJSON); err != nil {
				_ = rows.Close()
				return fmt.Errorf("scan expired lease: %w", err)
			}
			r.drainOnFail = drainInt != 0
			expired = append(expired, r)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return fmt.Errorf("iterate expired leases: %w", err)
		}
		_ = rows.Close()

		for _, r := range expired {
			if r.attempts < r.maxAttempts {
				res, err := conn.ExecContext(ctx,
					`UPDATE steps
					 SET status = ?, err_msg = 'lease expired', next_retry_at = ?, lease_owner = '', lease_expires_at = NULL
					 WHERE run_id = ? AND step_id = ? AND status = ? AND fence_token = ?`,
					string(StepStatusNotStarted), nowNano,
					r.runID, r.stepID, string(StepStatusRunning), r.fenceToken,
				)
				if err != nil {
					return fmt.Errorf("reset expired step %q/%q: %w", r.runID, r.stepID, err)
				}
				n, _ := res.RowsAffected()
				reaped += int(n)
				continue
			}

			var runStatus string
			err := conn.QueryRowContext(ctx,
				`SELECT r.status FROM steps s JOIN runs r ON r.id = s.run_id
				 WHERE s.run_id = ? AND s.step_id = ? AND s.status = ? AND s.fence_token = ?`,
				r.runID, r.stepID, string(StepStatusRunning), r.fenceToken,
			).Scan(&runStatus)
			if errors.Is(err, sql.ErrNoRows) || WorkflowStatus(runStatus) != WorkflowStatusRunning {
				continue
			}
			if err != nil {
				return fmt.Errorf("recheck expired step %q/%q: %w", r.runID, r.stepID, err)
			}

			if err := markStepExhausted(ctx, conn, r.runID, r.stepID, r.handler, r.inputBytes, r.depsJSON, "lease expired: max attempts reached", r.attempts, r.drainOnFail, nowNano); err != nil {
				return err
			}
			reaped++
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return reaped, nil
}

// ListDLQ returns all dead-letter queue entries ordered by insertion ID.
func (s *SQLiteStore) ListDLQ(ctx context.Context) ([]DLQEntry, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, run_id, step_id, handler, input_json, last_error, attempts, failed_at
		 FROM dlq ORDER BY id ASC`,
	)
	if err != nil {
		return nil, fmt.Errorf("list dlq: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var entries []DLQEntry
	for rows.Next() {
		var e DLQEntry
		var inputBytes []byte
		var failedNano int64
		if err := rows.Scan(&e.ID, &e.RunID, &e.StepID, &e.Handler, &inputBytes, &e.LastError, &e.Attempts, &failedNano); err != nil {
			return nil, fmt.Errorf("scan dlq entry: %w", err)
		}
		e.Input = bytes.Clone(inputBytes)
		e.FailedAt = time.Unix(0, failedNano).UTC()
		entries = append(entries, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate dlq entries: %w", err)
	}
	return entries, nil
}

func markStepExhausted(
	ctx context.Context,
	conn *sql.Conn,
	runID, stepID, handler string,
	inputBytes, dependentsJSON []byte,
	errMsg string,
	attempts int,
	drainOnFail bool,
	nowNano int64,
) error {
	if _, err := conn.ExecContext(ctx,
		`UPDATE steps
		 SET status = ?, err_msg = ?, lease_owner = '', lease_expires_at = NULL, finished_at = ?
		 WHERE run_id = ? AND step_id = ?`,
		string(StepStatusFailed), errMsg, nowNano, runID, stepID,
	); err != nil {
		return fmt.Errorf("mark step failed %q/%q: %w", runID, stepID, err)
	}

	if _, err := conn.ExecContext(ctx,
		`INSERT INTO dlq (run_id, step_id, handler, input_json, last_error, attempts, failed_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?)`,
		runID, stepID, handler, nullableBytes(inputBytes), errMsg, attempts, nowNano,
	); err != nil {
		return fmt.Errorf("insert dlq %q/%q: %w", runID, stepID, err)
	}

	var dependents []string
	if err := json.Unmarshal(dependentsJSON, &dependents); err != nil {
		return fmt.Errorf("unmarshal dependents %q/%q: %w", runID, stepID, err)
	}
	if err := cancelDescendants(ctx, conn, runID, dependents, nowNano); err != nil {
		return err
	}

	if !drainOnFail {
		if _, err := conn.ExecContext(ctx,
			`UPDATE steps
			 SET status = ?, lease_expires_at = NULL, finished_at = COALESCE(finished_at, ?)
			 WHERE run_id = ? AND step_id != ? AND status IN (?, ?)`,
			string(StepStatusCancelled), nowNano, runID, stepID,
			string(StepStatusNotStarted), string(StepStatusRunning),
		); err != nil {
			return fmt.Errorf("cancel remaining steps %q: %w", runID, err)
		}
		if _, err := conn.ExecContext(ctx,
			`UPDATE runs
			 SET status = ?, err_msg = ?, completed_at = ?
			 WHERE id = ? AND status = ?`,
			string(WorkflowStatusFailed), errMsg, nowNano, runID, string(WorkflowStatusRunning),
		); err != nil {
			return fmt.Errorf("fail run %q: %w", runID, err)
		}
		return nil
	}

	if _, err := conn.ExecContext(ctx,
		`UPDATE runs SET err_msg = ? WHERE id = ? AND err_msg = ''`,
		errMsg, runID,
	); err != nil {
		return fmt.Errorf("record run error %q: %w", runID, err)
	}

	return maybeFinalizeRun(ctx, conn, runID, nowNano)
}

func cancelDescendants(ctx context.Context, conn *sql.Conn, runID string, roots []string, nowNano int64) error {
	queue := append([]string(nil), roots...)
	seen := make(map[string]struct{})
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if _, ok := seen[cur]; ok {
			continue
		}
		seen[cur] = struct{}{}

		var depsJSON []byte
		var status string
		err := conn.QueryRowContext(ctx,
			`SELECT status, dependents_json FROM steps WHERE run_id = ? AND step_id = ?`,
			runID, cur,
		).Scan(&status, &depsJSON)
		if err != nil {
			return fmt.Errorf("load descendant %q/%q: %w", runID, cur, err)
		}
		if StepStatus(status) == StepStatusNotStarted {
			if _, err := conn.ExecContext(ctx,
				`UPDATE steps SET status = ?, finished_at = ? WHERE run_id = ? AND step_id = ?`,
				string(StepStatusCancelled), nowNano, runID, cur,
			); err != nil {
				return fmt.Errorf("cancel descendant %q/%q: %w", runID, cur, err)
			}
		}
		var next []string
		if err := json.Unmarshal(depsJSON, &next); err != nil {
			return fmt.Errorf("unmarshal descendant deps %q/%q: %w", runID, cur, err)
		}
		queue = append(queue, next...)
	}
	return nil
}

func maybeFinalizeRun(ctx context.Context, conn *sql.Conn, runID string, nowNano int64) error {
	var unfinished int
	if err := conn.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM steps WHERE run_id = ? AND status IN (?, ?)`,
		runID, string(StepStatusNotStarted), string(StepStatusRunning),
	).Scan(&unfinished); err != nil {
		return fmt.Errorf("count unfinished steps %q: %w", runID, err)
	}
	if unfinished > 0 {
		return nil
	}

	var failedCount int
	if err := conn.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM steps WHERE run_id = ? AND status = ?`,
		runID, string(StepStatusFailed),
	).Scan(&failedCount); err != nil {
		return fmt.Errorf("count failed steps %q: %w", runID, err)
	}

	finalStatus := WorkflowStatusCompleted
	if failedCount > 0 {
		finalStatus = WorkflowStatusFailed
	}

	if _, err := conn.ExecContext(ctx,
		`UPDATE runs SET status = ?, completed_at = ? WHERE id = ? AND status = ?`,
		string(finalStatus), nowNano, runID, string(WorkflowStatusRunning),
	); err != nil {
		return fmt.Errorf("finalize run %q: %w", runID, err)
	}
	return nil
}

func resolveClaimedInput(ctx context.Context, conn *sql.Conn, runID string, stepInput, runInput []byte, dependsOn []string) (json.RawMessage, error) {
	if len(stepInput) > 0 {
		return bytes.Clone(stepInput), nil
	}
	if len(dependsOn) == 0 {
		return bytes.Clone(runInput), nil
	}
	if len(dependsOn) == 1 {
		var out []byte
		if err := conn.QueryRowContext(ctx,
			`SELECT output_json FROM steps WHERE run_id = ? AND step_id = ?`,
			runID, dependsOn[0],
		).Scan(&out); err != nil {
			return nil, fmt.Errorf("load parent output %q/%q: %w", runID, dependsOn[0], err)
		}
		return bytes.Clone(out), nil
	}

	merged := make(map[string]json.RawMessage, len(dependsOn))
	for _, parentID := range dependsOn {
		var out []byte
		if err := conn.QueryRowContext(ctx,
			`SELECT output_json FROM steps WHERE run_id = ? AND step_id = ?`,
			runID, parentID,
		).Scan(&out); err != nil {
			return nil, fmt.Errorf("load parent output %q/%q: %w", runID, parentID, err)
		}
		if len(out) > 0 {
			merged[parentID] = json.RawMessage(bytes.Clone(out))
		} else {
			merged[parentID] = json.RawMessage("null")
		}
	}
	raw, err := json.Marshal(merged)
	if err != nil {
		return nil, fmt.Errorf("marshal merged parent inputs: %w", err)
	}
	return raw, nil
}

func scanStepRecord(runID string, rows *sql.Rows) (StepRecord, error) {
	var rec StepRecord
	var status string
	var dependsOnJSON, dependentsJSON, inputBytes, outputBytes []byte
	var nextRetryNano, leaseExpNano, startedNano, finishedNano sql.NullInt64

	if err := rows.Scan(
		&rec.StepID, &rec.Handler, &status, &rec.PendingDeps,
		&dependsOnJSON, &dependentsJSON, &inputBytes, &outputBytes, &rec.ErrMsg,
		&rec.Attempt, &rec.MaxAttempts, &nextRetryNano,
		&rec.LeaseOwner, &leaseExpNano, &rec.FenceToken,
		&startedNano, &finishedNano,
	); err != nil {
		return StepRecord{}, err
	}

	rec.RunID = runID
	rec.Status = StepStatus(status)
	if len(dependsOnJSON) > 0 {
		_ = json.Unmarshal(dependsOnJSON, &rec.DependsOn)
	}
	if len(dependentsJSON) > 0 {
		_ = json.Unmarshal(dependentsJSON, &rec.Dependents)
	}
	rec.Input = bytes.Clone(inputBytes)
	rec.Output = bytes.Clone(outputBytes)
	rec.NextRetryAt = parseNullNano(nextRetryNano)
	rec.LeaseExpiresAt = parseNullNano(leaseExpNano)
	rec.StartedAt = parseNullNano(startedNano)
	rec.FinishedAt = parseNullNano(finishedNano)
	return rec, nil
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func nullableBytes(b []byte) any {
	if len(b) == 0 {
		return nil
	}
	return b
}

func nullableTimeNano(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t.UTC().UnixNano()
}

func parseNullNano(n sql.NullInt64) time.Time {
	if !n.Valid {
		return time.Time{}
	}
	return time.Unix(0, n.Int64).UTC()
}
