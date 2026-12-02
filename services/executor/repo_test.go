package main

import (
	"context"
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
