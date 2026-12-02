package main

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/automata-tech/distributed-systems-interview/services/common/messages"
	commonMocks "github.com/automata-tech/distributed-systems-interview/services/common/mocks"
	"github.com/automata-tech/distributed-systems-interview/services/driver/instrument"
)

// hangingInstrument behaves as the real one does for a hang: Run never returns
// on its own, and only the instrument's ledger shows the job ending. hangEnds
// plays the instrument's own timer.
type hangingInstrument struct {
	mu         sync.Mutex
	id         string
	retryable  bool
	busy       bool
	current    string
	executions []instrument.Execution
	started    chan struct{}
}

func newHangingInstrument(retryable bool) *hangingInstrument {
	return &hangingInstrument{id: "plate-reader-1", retryable: retryable, started: make(chan struct{})}
}

func (h *hangingInstrument) Run(ctx context.Context, job instrument.Job) (instrument.Outcome, error) {
	h.mu.Lock()
	h.busy = true
	h.current = job.JobID
	h.executions = append(h.executions, instrument.Execution{
		JobID: job.JobID, RunID: job.RunID, StepName: job.StepName, Outcome: instrument.OutcomeRunning,
	})
	h.mu.Unlock()
	close(h.started)
	<-ctx.Done()
	return instrument.Outcome{}, ctx.Err()
}

func (h *hangingInstrument) Status() instrument.Status {
	h.mu.Lock()
	defer h.mu.Unlock()
	execs := append([]instrument.Execution{}, h.executions...)
	return instrument.Status{DeviceID: h.id, Busy: h.busy, CurrentJobID: h.current, Executions: execs}
}

func (h *hangingInstrument) DeviceID() string        { return h.id }
func (h *hangingInstrument) FailuresRetryable() bool { return h.retryable }

func (h *hangingInstrument) hangEnds(outcome string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for i := range h.executions {
		if h.executions[i].Outcome == instrument.OutcomeRunning {
			h.executions[i].Outcome = outcome
		}
	}
	h.busy = false
}

func hangCommand() messages.JobCommand {
	return messages.JobCommand{JobID: "run-1-read-1", RunID: "run-1", StepName: "read", Device: "plate-reader-1", Attempt: 1}
}

func TestHungJobIsReportedFromStatus(t *testing.T) {
	for _, retryable := range []bool{false, true} {
		t.Run("retryable="+map[bool]string{true: "true", false: "false"}[retryable], func(t *testing.T) {
			in := newHangingInstrument(retryable)
			pub := commonMocks.NewPublisher()
			pub.On("Publish", mock.Anything, "lab.result.plate-reader-1", mock.Anything).Return(nil).Once()
			store := commonMocks.NewStore("lab-data")

			done := make(chan error, 1)
			go func() { done <- handleCommand(context.Background(), in, pub, store, hangCommand()) }()
			<-in.started
			in.hangEnds(instrument.OutcomeHung)

			select {
			case err := <-done:
				require.NoError(t, err)
			case <-time.After(2 * time.Second):
				t.Fatal("driver did not report the hang")
			}
			res := decodeResult(t, pub.Published)
			require.Equal(t, messages.StatusHung, res.Status)
			require.Equal(t, retryable, res.Retryable, "a hung result carries the instrument's retryable flag")
		})
	}
}

func TestBusyDuringHangRefusesRedelivery(t *testing.T) {
	in := newHangingInstrument(true)
	pub := commonMocks.NewPublisher()
	pub.On("Publish", mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	store := commonMocks.NewStore("lab-data")

	done := make(chan error, 1)
	go func() { done <- handleCommand(context.Background(), in, pub, store, hangCommand()) }()
	<-in.started

	err := handleCommand(context.Background(), in, pub, store, hangCommand())
	require.True(t, errors.Is(err, instrument.ErrBusy), "a redelivered command must be refused while the device is busy")

	in.hangEnds(instrument.OutcomeHung)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("driver did not finish after the hang ended")
	}
}

func TestRestartReportsHungFromLedgerWithoutRunning(t *testing.T) {
	in := newHangingInstrument(false)
	in.executions = []instrument.Execution{{
		JobID: "run-1-read-1", RunID: "run-1", StepName: "read", Outcome: instrument.OutcomeHung, Error: "instrument restarted during the job",
	}}
	pub := commonMocks.NewPublisher()
	pub.On("Publish", mock.Anything, "lab.result.plate-reader-1", mock.Anything).Return(nil).Once()
	store := commonMocks.NewStore("lab-data")

	require.NoError(t, handleCommand(context.Background(), in, pub, store, hangCommand()))

	select {
	case <-in.started:
		t.Fatal("a job already in the ledger must not run again")
	default:
	}
	res := decodeResult(t, pub.Published)
	require.Equal(t, messages.StatusHung, res.Status)
}

func TestHungResultCarriesInstrumentRetryable(t *testing.T) {
	for _, retryable := range []bool{false, true} {
		in := newHangingInstrument(retryable)
		pub := commonMocks.NewPublisher()
		pub.On("Publish", mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()

		exec := instrument.Execution{JobID: "run-1-read-1", RunID: "run-1", StepName: "read", Outcome: instrument.OutcomeHung}
		require.NoError(t, publishOutcome(context.Background(), in, pub, hangCommand(), exec, ""))

		require.Equal(t, retryable, decodeResult(t, pub.Published).Retryable, "retryable=%v", retryable)
	}
}

func TestResultEchoesCommandAttempt(t *testing.T) {
	job := instrument.Job{JobID: "run-1-read-2", RunID: "run-1", StepName: "read"}
	in := newPlateReader(t, job)
	pub, store := newResults(t)
	cmd := messages.JobCommand{JobID: "run-1-read-2", RunID: "run-1", StepName: "read", Device: "plate-reader-1", Attempt: 2}

	require.NoError(t, handleCommand(context.Background(), in, pub, store, cmd))

	require.Equal(t, 2, decodeResult(t, pub.Published).Attempt)
}
