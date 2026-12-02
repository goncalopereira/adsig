package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/lib/pq"
)

// runRow and stepRow are what the database stores. They are not the API shape:
// the service maps them to RunView and StepView.
type runRow struct {
	ID           string
	WorkflowName string
	Status       string
	CreatedAt    time.Time
	StartedAt    *time.Time
	FinishedAt   *time.Time
}

type stepRow struct {
	Name       string
	DeviceID   string
	DependsOn  []string
	Status     string
	StartedAt  *time.Time
	FinishedAt *time.Time
	Error      *string
	DataRef    *string
}

// stepRepo is the database. It runs SQL and nothing else: the service decides
// which status changes are allowed. The status words written in the SQL below
// ('running', 'completed', 'failed') must match the Run* and Step* constants in models.go.
type stepRepo interface {
	InsertRun(ctx context.Context, runID, workflowName string, steps []StepTemplate) error
	// FindRun returns the run without its steps. It reports false, with no error,
	// when there is no run with that id.
	FindRun(ctx context.Context, runID string) (runRow, bool, error)
	ListSteps(ctx context.Context, runID string) ([]stepRow, error)
	ListRunIDs(ctx context.Context) ([]string, error)
	SetRunStatus(ctx context.Context, runID, from, to string) (bool, error)
	SetStepStatus(ctx context.Context, runID, stepName, from, to string) (bool, error)
	// CancelRun cancels a pending or running run and its pending or running steps
	// in one transaction. It reports false, with no error, when the run is finished
	// or does not exist.
	CancelRun(ctx context.Context, runID string) (bool, error)
	SetStepResult(ctx context.Context, runID, stepName, to, errMsg, dataRef string) (bool, error)
}

type pgRepo struct {
	db *sql.DB
}

func (r pgRepo) InsertRun(ctx context.Context, runID, workflowName string, steps []StepTemplate) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx,
		`INSERT INTO runs (id, workflow_name) VALUES ($1, $2)`, runID, workflowName); err != nil {
		return fmt.Errorf("insert run: %w", err)
	}
	for position, st := range steps {
		// A nil slice would be stored as NULL, not as an empty array.
		deps := append([]string{}, st.DependsOn...)
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO steps (run_id, name, position, device_id, depends_on) VALUES ($1, $2, $3, $4, $5)`,
			runID, st.Name, position, st.DeviceID, pq.Array(deps)); err != nil {
			return fmt.Errorf("insert step %s: %w", st.Name, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	return nil
}

func (r pgRepo) FindRun(ctx context.Context, runID string) (runRow, bool, error) {
	var run runRow
	err := r.db.QueryRowContext(ctx,
		`SELECT id, workflow_name, status, created_at, started_at, finished_at FROM runs WHERE id = $1`,
		runID).Scan(&run.ID, &run.WorkflowName, &run.Status, &run.CreatedAt, &run.StartedAt, &run.FinishedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return runRow{}, false, nil
	}
	if err != nil {
		return runRow{}, false, fmt.Errorf("find run %s: %w", runID, err)
	}
	return run, true, nil
}

func (r pgRepo) ListSteps(ctx context.Context, runID string) ([]stepRow, error) {
	rows, err := r.db.QueryContext(ctx,
		`SELECT name, device_id, depends_on, status, started_at, finished_at, error, data_ref
		   FROM steps WHERE run_id = $1 ORDER BY position`, runID)
	if err != nil {
		return nil, fmt.Errorf("list steps of %s: %w", runID, err)
	}
	defer func() { _ = rows.Close() }()
	var steps []stepRow
	for rows.Next() {
		var st stepRow
		var deps pq.StringArray
		if err := rows.Scan(&st.Name, &st.DeviceID, &deps, &st.Status,
			&st.StartedAt, &st.FinishedAt, &st.Error, &st.DataRef); err != nil {
			return nil, fmt.Errorf("scan step of %s: %w", runID, err)
		}
		st.DependsOn = []string(deps)
		steps = append(steps, st)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list steps of %s: %w", runID, err)
	}
	return steps, nil
}

func (r pgRepo) ListRunIDs(ctx context.Context) ([]string, error) {
	rows, err := r.db.QueryContext(ctx, `SELECT id FROM runs ORDER BY created_at DESC`)
	if err != nil {
		return nil, fmt.Errorf("list runs: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan run id: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list runs: %w", err)
	}
	return ids, nil
}

// SetRunStatus moves a run from one status to another. It reports false if the run was not in `from`.
func (r pgRepo) SetRunStatus(ctx context.Context, runID, from, to string) (bool, error) {
	res, err := r.db.ExecContext(ctx,
		`UPDATE runs SET status = $1,
		        started_at  = CASE WHEN $1 = 'running' THEN now() ELSE started_at END,
		        finished_at = CASE WHEN $1 IN ('completed', 'failed', 'cancelled') THEN now() ELSE finished_at END
		   WHERE id = $2 AND status = $3`,
		to, runID, from)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

// CancelRun is one transaction, so a run is never cancelled with steps still moving.
func (r pgRepo) CancelRun(ctx context.Context, runID string) (bool, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.ExecContext(ctx,
		`UPDATE runs SET status = $1, finished_at = now()
		   WHERE id = $2 AND status IN ($3, $4)`,
		RunCancelled, runID, RunPending, RunRunning)
	if err != nil {
		return false, fmt.Errorf("cancel run %s: %w", runID, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	if n == 0 {
		return false, nil
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE steps SET status = $1, finished_at = now()
		   WHERE run_id = $2 AND status IN ($3, $4)`,
		StepCancelled, runID, StepPending, StepRunning); err != nil {
		return false, fmt.Errorf("cancel steps of %s: %w", runID, err)
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit: %w", err)
	}
	return true, nil
}

// SetStepResult records a step's outcome. It only applies to a running step.
func (r pgRepo) SetStepResult(ctx context.Context, runID, stepName, to, errMsg, dataRef string) (bool, error) {
	res, err := r.db.ExecContext(ctx,
		`UPDATE steps SET status = $1, finished_at = now(),
		        error = NULLIF($2, ''), data_ref = NULLIF($3, '')
		   WHERE run_id = $4 AND name = $5 AND status = $6`,
		to, errMsg, dataRef, runID, stepName, StepRunning)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

// SetStepStatus moves a step from one status to another. It reports false if the step was not in `from`.
func (r pgRepo) SetStepStatus(ctx context.Context, runID, stepName, from, to string) (bool, error) {
	res, err := r.db.ExecContext(ctx,
		`UPDATE steps SET status = $1, started_at = CASE WHEN $1 = 'running' THEN now() ELSE NULL END
		   WHERE run_id = $2 AND name = $3 AND status = $4`,
		to, runID, stepName, from)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}
