package instrument_test

import (
	"context"
	"testing"

	"github.com/automata-tech/distributed-systems-interview/services/driver/instrument"
	"github.com/automata-tech/distributed-systems-interview/services/driver/instrument/mocks"
	"github.com/stretchr/testify/require"
)

func TestHappyPathStates(t *testing.T) {
	job := instrument.Job{JobID: "job-1", RunID: "run-1", StepName: "read"}
	in := mocks.New(t, mocks.Options{DeviceID: "plate-reader-1", ProducesData: true}).
		ExpectStates(job, mocks.StateIdle, mocks.StateRunning, mocks.StateCompleted, mocks.StateIdle).
		ExpectRun(job, instrument.Outcome{JobID: job.JobID, Data: []byte("well,absorbance\n")}, nil)

	// 0 Idle
	st := in.Status()
	require.False(t, st.Busy)
	require.Empty(t, st.CurrentJobID)

	// 1 Running
	st = in.Status()
	require.True(t, st.Busy)
	require.Equal(t, job.JobID, st.CurrentJobID)

	out, err := in.Run(context.Background(), job)
	require.NoError(t, err)
	require.Empty(t, out.Error)
	require.NotEmpty(t, out.Data)

	// 2 Completed
	st = in.Status()
	require.False(t, st.Busy)
	require.Len(t, st.Executions, 1)
	require.Equal(t, instrument.OutcomeCompleted, st.Executions[0].Outcome)
	require.NotNil(t, st.Executions[0].DataSHA256)

	// 3 Idle, ledger agrees
	st = in.Status()
	require.False(t, st.Busy)
	require.Empty(t, st.CurrentJobID)

	lines := in.Ledger().Lines()
	require.Len(t, lines, 2)
	require.Equal(t, instrument.OutcomeRunning, lines[0].Outcome)
	require.Equal(t, instrument.OutcomeCompleted, lines[1].Outcome)
	require.Equal(t, lines[0].ExecutionID, lines[1].ExecutionID)
}
