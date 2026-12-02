package instrument_test

import (
	"context"
	"testing"

	"github.com/automata-tech/distributed-systems-interview/services/driver/instrument"
	"github.com/automata-tech/distributed-systems-interview/services/driver/instrument/mocks"
	"github.com/stretchr/testify/require"
)

func TestHappyPathWithInMemoryLedger(t *testing.T) {
	job := instrument.Job{JobID: "job-1", RunID: "run-1", StepName: "read"}
	in := mocks.New(t, mocks.Options{DeviceID: "plate-reader-1", ProducesData: true}).
		ExpectStates(job, mocks.StateIdle, mocks.StateRunning, mocks.StateCompleted, mocks.StateIdle).
		ExpectRun(job, instrument.Outcome{JobID: job.JobID, Data: []byte("well,absorbance\n")}, nil)

	require.False(t, in.Status().Busy)
	require.True(t, in.Status().Busy)
	out, err := in.Run(context.Background(), job)
	require.NoError(t, err)
	require.Empty(t, out.Error)
	require.False(t, in.Status().Busy)
	require.False(t, in.Status().Busy)

	lines := in.Ledger().Lines()
	require.Len(t, lines, 2)
	require.Equal(t, instrument.OutcomeRunning, lines[0].Outcome)
	require.Equal(t, instrument.OutcomeCompleted, lines[1].Outcome)
	require.Equal(t, lines[0].ExecutionID, lines[1].ExecutionID)
	require.NotNil(t, lines[1].DataSHA256)

	execs := in.Ledger().Executions()
	require.Len(t, execs, 1)
	require.Equal(t, instrument.OutcomeCompleted, execs[0].Outcome)
}
