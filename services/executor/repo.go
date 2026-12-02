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
	UpdatedAt    time.Time
	StartedAt    *time.Time
	FinishedAt   *time.Time
}

type stepRow struct {
	Name       string
	DeviceID   string
	DependsOn  []string
	Status     string
	Attempts   int
	RetryAt    *time.Time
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
	// ApplyDecision writes one decision in a single transaction: each start whose
	// step is still pending becomes running and gets an outbox row, and the run's
	// status is set if the decision ends it. It returns the outbox rows it wrote.
	ApplyDecision(ctx context.Context, runID string, d Decision) ([]outboxRow, error)
	// DrainOutbox hands up to limit unpublished rows to send, oldest first, and
	// marks each published once send succeeds. It stops at the first failure, so
	// commands go out in order.
	DrainOutbox(ctx context.Context, limit int, send func(outboxRow) error) error
	// CancelRun cancels a pending or running run, its pending or running steps,
	// and its unpublished outbox rows, in one transaction. It reports false, with
	// no error, when the run is finished or does not exist.
	CancelRun(ctx context.Context, runID string) (bool, error)
	// SetStepResult records an attempt's outcome. It applies only while that
	// attempt is the step's current one and the step is still running.
	SetStepResult(ctx context.Context, runID, stepName string, attempt int, to, errMsg, dataRef string) (bool, error)
	// DueRetries returns the runs that have a step whose retry wait has passed.
	DueRetries(ctx context.Context) ([]string, error)
}

// outboxRow is one command waiting to be published. The command itself is built
// from it by the service, so the repo does not know the wire format.
type outboxRow struct {
	ID       int64
	RunID    string
	StepName string
	DeviceID string
	Attempt  int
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
		`SELECT id, workflow_name, status, created_at, updated_at, started_at, finished_at FROM runs WHERE id = $1`,
		runID).Scan(&run.ID, &run.WorkflowName, &run.Status, &run.CreatedAt, &run.UpdatedAt, &run.StartedAt, &run.FinishedAt)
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
		`SELECT name, device_id, depends_on, status, attempts, retry_at, started_at, finished_at, error, data_ref
		   FROM steps WHERE run_id = $1 ORDER BY position`, runID)
	if err != nil {
		return nil, fmt.Errorf("list steps of %s: %w", runID, err)
	}
	defer func() { _ = rows.Close() }()
	var steps []stepRow
	for rows.Next() {
		var st stepRow
		var deps pq.StringArray
		if err := rows.Scan(&st.Name, &st.DeviceID, &deps, &st.Status, &st.Attempts,
			&st.RetryAt, &st.StartedAt, &st.FinishedAt, &st.Error, &st.DataRef); err != nil {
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
	// Deleted, not marked published: a row marked published would record a command
	// as sent that never was. A row the relay already sent is no longer pending.
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM outbox WHERE run_id = $1 AND published_at IS NULL`, runID); err != nil {
		return false, fmt.Errorf("clear outbox of %s: %w", runID, err)
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit: %w", err)
	}
	return true, nil
}

// SetStepResult records an attempt's outcome. It only applies while that attempt
// is the step's current one and the step is still running.
func (r pgRepo) SetStepResult(ctx context.Context, runID, stepName string, attempt int, to, errMsg, dataRef string) (bool, error) {
	res, err := r.db.ExecContext(ctx,
		`UPDATE steps SET status = $1,
		        finished_at = CASE WHEN $1 = 'pending' THEN NULL ELSE now() END,
		        retry_at = CASE WHEN $1 = 'pending' THEN now() + make_interval(secs => $8) ELSE NULL END,
		        error = NULLIF($2, ''), data_ref = NULLIF($3, '')
		   WHERE run_id = $4 AND name = $5 AND status = $6 AND attempts = $7`,
		to, errMsg, dataRef, runID, stepName, StepRunning, attempt, retryDelay.Seconds())
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

// DueRetries lists the runs with a step whose retry wait has passed, so the
// relay can start those attempts.
func (r pgRepo) DueRetries(ctx context.Context) ([]string, error) {
	rows, err := r.db.QueryContext(ctx,
		`SELECT DISTINCT s.run_id FROM steps s JOIN runs r ON r.id = s.run_id
		   WHERE s.status = 'pending' AND s.retry_at <= now() AND r.status = 'running'`)
	if err != nil {
		return nil, fmt.Errorf("list due retries: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan due retry: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list due retries: %w", err)
	}
	return ids, nil
}

// ApplyDecision is one transaction, so a step is never marked running without
// its command being recorded in the outbox.
func (r pgRepo) ApplyDecision(ctx context.Context, runID string, d Decision) ([]outboxRow, error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var rows []outboxRow
	for _, s := range d.Starts {
		row := outboxRow{RunID: runID, StepName: s.Name, DeviceID: s.DeviceID}
		err := tx.QueryRowContext(ctx,
			`UPDATE steps SET status = $1, started_at = now(), attempts = attempts + 1, error = NULL, retry_at = NULL
			   WHERE run_id = $2 AND name = $3 AND status = $4
			     AND (retry_at IS NULL OR retry_at <= now())
			   RETURNING attempts`,
			StepRunning, runID, s.Name, StepPending).Scan(&row.Attempt)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("start %s: %w", s.Name, err)
		}
		if err := tx.QueryRowContext(ctx,
			`INSERT INTO outbox (run_id, step_name, device_id, attempt) VALUES ($1, $2, $3, $4) RETURNING id`,
			runID, s.Name, s.DeviceID, row.Attempt).Scan(&row.ID); err != nil {
			return nil, fmt.Errorf("outbox %s: %w", s.Name, err)
		}
		rows = append(rows, row)
	}
	if d.RunStatus != "" {
		if _, err := tx.ExecContext(ctx,
			`UPDATE runs SET status = $1, finished_at = now()
			   WHERE id = $2 AND status = $3`,
			d.RunStatus, runID, RunRunning); err != nil {
			return nil, fmt.Errorf("finish run %s: %w", runID, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit: %w", err)
	}
	return rows, nil
}

// DrainOutbox locks the batch for the length of the transaction, so two relays
// never send the same row at once (SKIP LOCKED lets the other one take the rest).
// If a mark fails, the batch rolls back and its rows are sent again: allowed,
// since a driver replays a command it has already run.
func (r pgRepo) DrainOutbox(ctx context.Context, limit int, send func(outboxRow) error) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.QueryContext(ctx,
		`SELECT id, run_id, step_name, device_id, attempt FROM outbox
		   WHERE published_at IS NULL ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return fmt.Errorf("read outbox: %w", err)
	}
	var batch []outboxRow
	for rows.Next() {
		var row outboxRow
		if err := rows.Scan(&row.ID, &row.RunID, &row.StepName, &row.DeviceID, &row.Attempt); err != nil {
			_ = rows.Close()
			return fmt.Errorf("scan outbox: %w", err)
		}
		batch = append(batch, row)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("read outbox: %w", err)
	}
	_ = rows.Close()

	var sendErr error
	for _, row := range batch {
		if sendErr = send(row); sendErr != nil {
			break
		}
		if _, err := tx.ExecContext(ctx,
			`UPDATE outbox SET published_at = now() WHERE id = $1`, row.ID); err != nil {
			return fmt.Errorf("mark outbox %d published: %w", row.ID, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	return sendErr
}
