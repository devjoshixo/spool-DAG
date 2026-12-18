package spool

import (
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
	status TEXT NOT NULL,
	started_at TEXT NOT NULL,
	finished_at TEXT
);

CREATE TABLE IF NOT EXISTS steps (
	workflow_id TEXT NOT NULL,
	step_id TEXT NOT NULL,
	handler TEXT NOT NULL,
	status TEXT NOT NULL,
	attempt INTEGER NOT NULL,
	input BLOB,
	output BLOB,
	err_msg TEXT NOT NULL DEFAULT '',
	started_at TEXT,
	finished_at TEXT,
	PRIMARY KEY (workflow_id, step_id),
	FOREIGN KEY (workflow_id) REFERENCES workflows(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS dlq (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	workflow_id TEXT NOT NULL,
	step_id TEXT NOT NULL,
	handler TEXT NOT NULL,
	input BLOB,
	last_error TEXT NOT NULL,
	attempts INTEGER NOT NULL,
	failed_at TEXT NOT NULL
);
`

// SQLiteStore persists workflow state in a local SQLite database.
type SQLiteStore struct {
	db *sql.DB
}

// OpenSQLite opens (or creates) a SQLite database at path and initializes the schema.
func OpenSQLite(path string) (*SQLiteStore, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open sqlite %q: %w", path, err)
	}
	// SQLite allows a single writer at a time; capping open connections prevents SQLITE_BUSY under parallel step updates.
	db.SetMaxOpenConns(1)

	ctx := context.Background()
	for _, pragma := range []string{
		"PRAGMA journal_mode=WAL;",
		"PRAGMA foreign_keys=ON;",
		"PRAGMA busy_timeout=5000;",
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

// CreateWorkflow atomically inserts wf and its initial step records.
func (s *SQLiteStore) CreateWorkflow(ctx context.Context, wf Workflow, steps []StepRecord, startedAt time.Time) error {
	defJSON, err := json.Marshal(wf)
	if err != nil {
		return fmt.Errorf("marshal workflow %q: %w", wf.ID, err)
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin create workflow tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var existing string
	err = tx.QueryRowContext(ctx, `SELECT id FROM workflows WHERE id = ?`, wf.ID).Scan(&existing)
	if err == nil {
		return fmt.Errorf("workflow %q: %w", wf.ID, ErrWorkflowExists)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("check workflow %q existence: %w", wf.ID, err)
	}

	if _, err := tx.ExecContext(ctx,
		`INSERT INTO workflows (id, definition_json, status, started_at) VALUES (?, ?, ?, ?)`,
		wf.ID, defJSON, string(WorkflowStatusRunning), formatTime(startedAt),
	); err != nil {
		return fmt.Errorf("insert workflow %q: %w", wf.ID, err)
	}

	stmt, err := tx.PrepareContext(ctx,
		`INSERT INTO steps (workflow_id, step_id, handler, status, attempt, input, output, err_msg, started_at, finished_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
	)
	if err != nil {
		return fmt.Errorf("prepare insert step: %w", err)
	}
	defer func() { _ = stmt.Close() }()

	for _, step := range steps {
		if _, err := stmt.ExecContext(ctx,
			wf.ID,
			step.StepID,
			step.Handler,
			string(step.Status),
			step.Attempt,
			[]byte(step.Input),
			[]byte(step.Output),
			step.ErrMsg,
			nullableTime(step.StartedAt),
			nullableTime(step.FinishedAt),
		); err != nil {
			return fmt.Errorf("insert step %q: %w", step.StepID, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit create workflow %q: %w", wf.ID, err)
	}
	return nil
}

// UpdateStep updates the state, attempt count, and output of a single step.
func (s *SQLiteStore) UpdateStep(ctx context.Context, workflowID string, step StepRecord) error {
	res, err := s.db.ExecContext(ctx,
		`UPDATE steps
		 SET status = ?, attempt = ?, output = ?, err_msg = ?, started_at = ?, finished_at = ?
		 WHERE workflow_id = ? AND step_id = ?`,
		string(step.Status),
		step.Attempt,
		[]byte(step.InputOrNilOutput(step.Output)),
		step.ErrMsg,
		nullableTime(step.StartedAt),
		nullableTime(step.FinishedAt),
		workflowID,
		step.StepID,
	)
	if err != nil {
		return fmt.Errorf("update step %q in %q: %w", step.StepID, workflowID, err)
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("rows affected step %q: %w", step.StepID, err)
	}
	if rows == 0 {
		return fmt.Errorf("step %q in %q: %w", step.StepID, workflowID, ErrWorkflowNotFound)
	}
	return nil
}

func (r StepRecord) InputOrNilOutput(b json.RawMessage) []byte {
	if len(b) == 0 {
		return nil
	}
	return b
}

// CompleteWorkflow records the terminal status and finish time of a workflow.
func (s *SQLiteStore) CompleteWorkflow(ctx context.Context, workflowID string, status WorkflowStatus, finishedAt time.Time) error {
	res, err := s.db.ExecContext(ctx,
		`UPDATE workflows SET status = ?, finished_at = ? WHERE id = ?`,
		string(status), formatTime(finishedAt), workflowID,
	)
	if err != nil {
		return fmt.Errorf("complete workflow %q: %w", workflowID, err)
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("rows affected workflow %q: %w", workflowID, err)
	}
	if rows == 0 {
		return fmt.Errorf("workflow %q: %w", workflowID, ErrWorkflowNotFound)
	}
	return nil
}

// PushDLQ appends a permanently failed step to the dead-letter queue.
func (s *SQLiteStore) PushDLQ(ctx context.Context, entry DLQEntry) error {
	if _, err := s.db.ExecContext(ctx,
		`INSERT INTO dlq (workflow_id, step_id, handler, input, last_error, attempts, failed_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?)`,
		entry.WorkflowID,
		entry.StepID,
		entry.Handler,
		[]byte(entry.Input),
		entry.LastError,
		entry.Attempts,
		formatTime(entry.FailedAt),
	); err != nil {
		return fmt.Errorf("push dlq (%s/%s): %w", entry.WorkflowID, entry.StepID, err)
	}
	return nil
}

// ListDLQ returns all dead-letter queue entries in insertion order.
func (s *SQLiteStore) ListDLQ(ctx context.Context) ([]DLQEntry, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, workflow_id, step_id, handler, input, last_error, attempts, failed_at
		 FROM dlq ORDER BY id ASC`,
	)
	if err != nil {
		return nil, fmt.Errorf("list dlq: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []DLQEntry
	for rows.Next() {
		var (
			e         DLQEntry
			input     []byte
			failedStr string
		)
		if err := rows.Scan(&e.ID, &e.WorkflowID, &e.StepID, &e.Handler, &input, &e.LastError, &e.Attempts, &failedStr); err != nil {
			return nil, fmt.Errorf("scan dlq entry: %w", err)
		}
		if len(input) > 0 {
			e.Input = json.RawMessage(input)
		}
		t, err := parseTime(failedStr)
		if err != nil {
			return nil, fmt.Errorf("parse dlq failed_at: %w", err)
		}
		e.FailedAt = t
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate dlq: %w", err)
	}
	return out, nil
}

// LoadWorkflow fetches a workflow definition and all its step records.
func (s *SQLiteStore) LoadWorkflow(ctx context.Context, workflowID string) (*StoredWorkflow, error) {
	var (
		defJSON    []byte
		statusStr  string
		startedStr string
		finished   sql.NullString
	)
	err := s.db.QueryRowContext(ctx,
		`SELECT definition_json, status, started_at, finished_at FROM workflows WHERE id = ?`,
		workflowID,
	).Scan(&defJSON, &statusStr, &startedStr, &finished)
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
	startedAt, err := parseTime(startedStr)
	if err != nil {
		return nil, fmt.Errorf("parse workflow started_at: %w", err)
	}
	var finishedAt time.Time
	if finished.Valid {
		finishedAt, err = parseTime(finished.String)
		if err != nil {
			return nil, fmt.Errorf("parse workflow finished_at: %w", err)
		}
	}

	rows, err := s.db.QueryContext(ctx,
		`SELECT step_id, handler, status, attempt, input, output, err_msg, started_at, finished_at
		 FROM steps WHERE workflow_id = ?`,
		workflowID,
	)
	if err != nil {
		return nil, fmt.Errorf("query steps for %q: %w", workflowID, err)
	}
	defer func() { _ = rows.Close() }()

	steps := make(map[string]StepRecord, len(wf.Steps))
	for rows.Next() {
		var (
			rec        StepRecord
			stepStatus string
			input      []byte
			output     []byte
			stepStart  sql.NullString
			stepFinish sql.NullString
		)
		if err := rows.Scan(
			&rec.StepID, &rec.Handler, &stepStatus, &rec.Attempt,
			&input, &output, &rec.ErrMsg, &stepStart, &stepFinish,
		); err != nil {
			return nil, fmt.Errorf("scan step for %q: %w", workflowID, err)
		}
		rec.Status = StepStatus(stepStatus)
		if len(input) > 0 {
			rec.Input = json.RawMessage(input)
		}
		if len(output) > 0 {
			rec.Output = json.RawMessage(output)
		}
		if stepStart.Valid {
			rec.StartedAt, err = parseTime(stepStart.String)
			if err != nil {
				return nil, fmt.Errorf("parse step started_at: %w", err)
			}
		}
		if stepFinish.Valid {
			rec.FinishedAt, err = parseTime(stepFinish.String)
			if err != nil {
				return nil, fmt.Errorf("parse step finished_at: %w", err)
			}
		}
		steps[rec.StepID] = rec
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate steps for %q: %w", workflowID, err)
	}

	return &StoredWorkflow{
		Workflow:   wf,
		Status:     WorkflowStatus(statusStr),
		StartedAt:  startedAt,
		FinishedAt: finishedAt,
		Steps:      steps,
	}, nil
}

// ListRunningWorkflows returns IDs of all workflows still in running status.
func (s *SQLiteStore) ListRunningWorkflows(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id FROM workflows WHERE status = ? ORDER BY started_at ASC`,
		string(WorkflowStatusRunning),
	)
	if err != nil {
		return nil, fmt.Errorf("list running workflows: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan running workflow id: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate running workflows: %w", err)
	}
	return ids, nil
}

func formatTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339Nano)
}

func nullableTime(t time.Time) sql.NullString {
	if t.IsZero() {
		return sql.NullString{}
	}
	return sql.NullString{String: formatTime(t), Valid: true}
}

func parseTime(s string) (time.Time, error) {
	return time.Parse(time.RFC3339Nano, s)
}
