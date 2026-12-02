package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	commonMocks "github.com/automata-tech/distributed-systems-interview/services/common/mocks"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

var (
	runColumns  = []string{"id", "workflow_name", "status", "created_at", "updated_at", "started_at", "finished_at"}
	stepColumns = []string{"name", "device_id", "depends_on", "status", "attempts", "retry_at", "started_at", "finished_at", "error", "data_ref"}
)

// expectGetRun queues the two reads GetRun makes: the run, then its steps.
func expectGetRun(m sqlmock.Sqlmock, runStatus, stepStatus string) {
	createdAt := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	m.ExpectQuery(`FROM runs WHERE id`).
		WithArgs("run-1").
		WillReturnRows(sqlmock.NewRows(runColumns).AddRow("run-1", "plate-run", runStatus, createdAt, createdAt, nil, nil))
	m.ExpectQuery(`FROM steps WHERE run_id`).
		WithArgs("run-1").
		WillReturnRows(sqlmock.NewRows(stepColumns).AddRow("read", "plate-reader-1", "{}", stepStatus, 1, nil, nil, nil, nil, nil))
}

func TestStartRunHappyPathThroughDB(t *testing.T) {
	db, dbMock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	// StartRun: the run goes pending -> running.
	dbMock.ExpectExec(`UPDATE runs SET status`).
		WithArgs(RunRunning, "run-1", RunPending).
		WillReturnResult(sqlmock.NewResult(0, 1))
	// dispatchReady: read the run as it is now.
	expectGetRun(dbMock, RunRunning, StepPending)
	// dispatch: the step goes pending -> running and its command is recorded in
	// the outbox, in one transaction, before anything is published.
	dbMock.ExpectBegin()
	dbMock.ExpectQuery(`UPDATE steps SET status`).
		WithArgs(StepRunning, "run-1", "read", StepPending).
		WillReturnRows(sqlmock.NewRows([]string{"attempts"}).AddRow(1))
	dbMock.ExpectQuery(`INSERT INTO outbox`).
		WithArgs("run-1", "read", "plate-reader-1", 1).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(1))
	dbMock.ExpectCommit()
	// The response: read the run again.
	expectGetRun(dbMock, RunRunning, StepRunning)
	// The relay sends the row, then marks it published.
	dbMock.ExpectBegin()
	dbMock.ExpectQuery(`FROM outbox`).
		WithArgs(outboxBatch).
		WillReturnRows(sqlmock.NewRows([]string{"id", "run_id", "step_name", "device_id", "attempt"}).
			AddRow(1, "run-1", "read", "plate-reader-1", 1))
	dbMock.ExpectExec(`UPDATE outbox SET published_at`).
		WithArgs(int64(1)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	dbMock.ExpectCommit()

	pub := commonMocks.NewPublisher()
	pub.On("Publish", mock.Anything, "lab.command.plate-reader-1", mock.Anything).Return(nil).Once()
	ex := &Executor{repo: pgRepo{db: db}, pub: pub}

	rv, err := ex.StartRun(context.Background(), "run-1")
	require.NoError(t, err)
	require.NoError(t, ex.dispatchPending(context.Background()))

	require.NoError(t, err)
	require.Equal(t, RunRunning, rv.Status)
	require.Equal(t, StepRunning, rv.Steps[0].Status)
	require.NoError(t, dbMock.ExpectationsWereMet())
	require.Len(t, pub.Published, 1)
	fixture, err := os.ReadFile("../common/testdata/command_read.json")
	require.NoError(t, err)
	require.JSONEq(t, string(fixture), string(pub.Published[0].Data))
}

func TestCancelRunThroughDB(t *testing.T) {
	dbDown := errors.New("db down")

	cases := []struct {
		name      string
		runRows   int64
		runErr    error
		stepErr   error
		wantSteps bool
		wantOK    bool
		wantErr   error
		wantTx    func(m sqlmock.Sqlmock)
	}{
		{
			name:      "pending or running run is cancelled with its steps",
			runRows:   1,
			wantSteps: true,
			wantOK:    true,
			wantTx: func(m sqlmock.Sqlmock) {
				m.ExpectCommit()
			},
		},
		{
			name:    "finished run changes nothing",
			runRows: 0,
			wantOK:  false,
			wantTx: func(m sqlmock.Sqlmock) {
				m.ExpectRollback()
			},
		},
		{
			name:    "run update fails",
			runErr:  dbDown,
			wantErr: dbDown,
			wantTx: func(m sqlmock.Sqlmock) {
				m.ExpectRollback()
			},
		},
		{
			name:      "step update fails, so the run stays as it was",
			runRows:   1,
			stepErr:   dbDown,
			wantSteps: true,
			wantErr:   dbDown,
			wantTx: func(m sqlmock.Sqlmock) {
				m.ExpectRollback()
			},
		},
		{
			name:      "commit fails, and database/sql does not roll back again",
			runRows:   1,
			wantSteps: true,
			wantErr:   dbDown,
			wantTx: func(m sqlmock.Sqlmock) {
				m.ExpectCommit().WillReturnError(dbDown)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db, dbMock, err := sqlmock.New()
			require.NoError(t, err)
			defer func() { _ = db.Close() }()

			dbMock.ExpectBegin()
			runUpdate := dbMock.ExpectExec(`UPDATE runs SET status`).
				WithArgs(RunCancelled, "run-1", RunPending, RunRunning)
			if tc.runErr != nil {
				runUpdate.WillReturnError(tc.runErr)
			} else {
				runUpdate.WillReturnResult(sqlmock.NewResult(0, tc.runRows))
			}
			if tc.wantSteps {
				stepUpdate := dbMock.ExpectExec(`UPDATE steps SET status`).
					WithArgs(StepCancelled, "run-1", StepPending, StepRunning)
				if tc.stepErr != nil {
					stepUpdate.WillReturnError(tc.stepErr)
				} else {
					stepUpdate.WillReturnResult(sqlmock.NewResult(0, 2))
				}
				if tc.stepErr == nil {
					dbMock.ExpectExec(`DELETE FROM outbox`).
						WithArgs("run-1").
						WillReturnResult(sqlmock.NewResult(0, 1))
				}
			}
			tc.wantTx(dbMock)

			ok, err := pgRepo{db: db}.CancelRun(context.Background(), "run-1")

			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.wantOK, ok)
			require.NoError(t, dbMock.ExpectationsWereMet())
		})
	}
}

func TestApplyDecisionThroughDB(t *testing.T) {
	dbDown := errors.New("db down")
	read := Decision{Starts: []StepState{{Name: "read", DeviceID: "plate-reader-1"}}}

	cases := []struct {
		name     string
		decision Decision
		wantRows []outboxRow
		wantErr  error
		setup    func(m sqlmock.Sqlmock)
	}{
		{
			name:     "pending start gets an outbox row",
			decision: read,
			wantRows: []outboxRow{{ID: 5, RunID: "run-1", StepName: "read", DeviceID: "plate-reader-1", Attempt: 1}},
			setup: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(`UPDATE steps SET status = \$1, started_at = now\(\), attempts = attempts \+ 1`).
					WithArgs(StepRunning, "run-1", "read", StepPending).
					WillReturnRows(sqlmock.NewRows([]string{"attempts"}).AddRow(1))
				m.ExpectQuery(`INSERT INTO outbox`).
					WithArgs("run-1", "read", "plate-reader-1", 1).
					WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(5))
				m.ExpectCommit()
			},
		},
		{
			name:     "step not pending writes no outbox row",
			decision: read,
			setup: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(`UPDATE steps SET status`).
					WithArgs(StepRunning, "run-1", "read", StepPending).
					WillReturnError(sql.ErrNoRows)
				m.ExpectCommit()
			},
		},
		{
			name:     "run finished in the same transaction",
			decision: Decision{RunStatus: RunCompleted},
			setup: func(m sqlmock.Sqlmock) {
				m.ExpectExec(`UPDATE runs SET status`).
					WithArgs(RunCompleted, "run-1", RunRunning).
					WillReturnResult(sqlmock.NewResult(0, 1))
				m.ExpectCommit()
			},
		},
		{
			name:     "step update fails, nothing is recorded",
			decision: read,
			wantErr:  dbDown,
			setup: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(`UPDATE steps SET status`).
					WithArgs(StepRunning, "run-1", "read", StepPending).
					WillReturnError(dbDown)
			},
		},
		{
			name:     "outbox insert fails, the step stays pending",
			decision: read,
			wantErr:  dbDown,
			setup: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(`UPDATE steps SET status`).
					WithArgs(StepRunning, "run-1", "read", StepPending).
					WillReturnRows(sqlmock.NewRows([]string{"attempts"}).AddRow(1))
				m.ExpectQuery(`INSERT INTO outbox`).
					WithArgs("run-1", "read", "plate-reader-1", 1).
					WillReturnError(dbDown)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db, dbMock, err := sqlmock.New()
			require.NoError(t, err)
			defer func() { _ = db.Close() }()

			dbMock.ExpectBegin()
			tc.setup(dbMock)
			if tc.wantErr != nil {
				dbMock.ExpectRollback()
			}

			rows, err := pgRepo{db: db}.ApplyDecision(context.Background(), "run-1", tc.decision)

			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.wantRows, rows)
			require.NoError(t, dbMock.ExpectationsWereMet())
		})
	}
}

func TestDrainOutboxThroughDB(t *testing.T) {
	dbDown := errors.New("db down")
	rowCols := []string{"id", "run_id", "step_name", "device_id", "attempt"}

	cases := []struct {
		name     string
		rows     [][]driver.Value
		sendErr  map[int64]error // send fails for these ids
		wantSent []int64
		wantErr  error
		wantOK   bool // commit expected
	}{
		{
			name:     "two rows sent in order, both marked",
			rows:     [][]driver.Value{{int64(1), "run-1", "read", "plate-reader-1", 1}, {int64(2), "run-1", "shake", "liquid-handler-1", 1}},
			wantSent: []int64{1, 2},
			wantOK:   true,
		},
		{
			name:     "send fails on the second row, the first stays marked",
			rows:     [][]driver.Value{{int64(1), "run-1", "read", "plate-reader-1", 1}, {int64(2), "run-1", "shake", "liquid-handler-1", 1}},
			sendErr:  map[int64]error{2: dbDown},
			wantSent: []int64{1, 2},
			wantErr:  dbDown,
			wantOK:   true,
		},
		{
			name:   "nothing waiting",
			wantOK: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db, dbMock, err := sqlmock.New()
			require.NoError(t, err)
			defer func() { _ = db.Close() }()

			dbMock.ExpectBegin()
			rows := sqlmock.NewRows(rowCols)
			for _, r := range tc.rows {
				rows.AddRow(r...)
			}
			dbMock.ExpectQuery(`FROM outbox`).WithArgs(outboxBatch).WillReturnRows(rows)
			for _, r := range tc.rows {
				id := r[0].(int64)
				if tc.sendErr[id] != nil {
					break
				}
				dbMock.ExpectExec(`UPDATE outbox SET published_at`).
					WithArgs(id).
					WillReturnResult(sqlmock.NewResult(0, 1))
			}
			dbMock.ExpectCommit()

			var got []int64
			err = pgRepo{db: db}.DrainOutbox(context.Background(), outboxBatch, func(row outboxRow) error {
				got = append(got, row.ID)
				return tc.sendErr[row.ID]
			})

			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.wantSent, got)
			require.NoError(t, dbMock.ExpectationsWereMet())
		})
	}
}

func TestSetStepResultPendingLeavesStepOpen(t *testing.T) {
	db, dbMock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	dbMock.ExpectExec(`retry_at = CASE WHEN \$1 = 'pending' THEN now\(\) \+ make_interval`).
		WithArgs(StepPending, "instrument error", "", "run-1", "read", StepRunning, 1, retryDelay.Seconds()).
		WillReturnResult(sqlmock.NewResult(0, 1))

	ok, err := pgRepo{db: db}.SetStepResult(context.Background(), "run-1", "read", 1, StepPending, "instrument error", "")

	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, dbMock.ExpectationsWereMet())
}

func TestDueRetriesThroughDB(t *testing.T) {
	db, dbMock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	dbMock.ExpectQuery(`retry_at <= now\(\)`).
		WillReturnRows(sqlmock.NewRows([]string{"run_id"}).AddRow("run-1"))

	ids, err := pgRepo{db: db}.DueRetries(context.Background())

	require.NoError(t, err)
	require.Equal(t, []string{"run-1"}, ids)
	require.NoError(t, dbMock.ExpectationsWereMet())
}
