package main

import (
	"context"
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
	runColumns  = []string{"id", "workflow_name", "status", "created_at", "started_at", "finished_at"}
	stepColumns = []string{"name", "device_id", "depends_on", "status", "started_at", "finished_at", "error", "data_ref"}
)

// expectGetRun queues the two reads GetRun makes: the run, then its steps.
func expectGetRun(m sqlmock.Sqlmock, runStatus, stepStatus string) {
	createdAt := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	m.ExpectQuery(`FROM runs WHERE id`).
		WithArgs("run-1").
		WillReturnRows(sqlmock.NewRows(runColumns).AddRow("run-1", "plate-run", runStatus, createdAt, nil, nil))
	m.ExpectQuery(`FROM steps WHERE run_id`).
		WithArgs("run-1").
		WillReturnRows(sqlmock.NewRows(stepColumns).AddRow("read", "plate-reader-1", "{}", stepStatus, nil, nil, nil, nil))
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
	// dispatch: the step goes pending -> running before its command is sent.
	dbMock.ExpectExec(`UPDATE steps SET status`).
		WithArgs(StepRunning, "run-1", "read", StepPending).
		WillReturnResult(sqlmock.NewResult(0, 1))
	// The response: read the run again.
	expectGetRun(dbMock, RunRunning, StepRunning)

	pub := commonMocks.NewPublisher()
	pub.On("Publish", mock.Anything, "lab.command.plate-reader-1", mock.Anything).Return(nil).Once()
	ex := &Executor{repo: pgRepo{db: db}, pub: pub}

	rv, err := ex.StartRun(context.Background(), "run-1")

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
