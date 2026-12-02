package main

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/automata-tech/distributed-systems-interview/services/common/bus"
	"github.com/automata-tech/distributed-systems-interview/services/common/messages"
	commonMocks "github.com/automata-tech/distributed-systems-interview/services/common/mocks"
	"github.com/automata-tech/distributed-systems-interview/services/driver/instrument"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

type fakeConsumer struct {
	handler    func(bus.Message)
	subscribed chan struct{}
	stopped    bool
}

func (f *fakeConsumer) Consume(handler func(bus.Message)) (func(), error) {
	f.handler = handler
	close(f.subscribed)
	return func() { f.stopped = true }, nil
}

func commandData(t *testing.T, job instrument.Job) []byte {
	t.Helper()
	data, err := json.Marshal(messages.JobCommand{JobID: job.JobID, RunID: job.RunID, StepName: job.StepName, Device: "plate-reader-1"})
	require.NoError(t, err)
	return data
}

func newPlateReader(t *testing.T, job instrument.Job) *commonMocks.Instrument {
	return commonMocks.New(t, commonMocks.Options{DeviceID: "plate-reader-1", ProducesData: true}).
		ExpectStates(job, commonMocks.StateIdle, commonMocks.StateCompleted).
		ExpectRun(job, instrument.Outcome{JobID: job.JobID, Data: []byte("well,absorbance\n")}, nil)
}

// newResults expects one result published and one object stored.
func newResults(t *testing.T) (*commonMocks.Publisher, *commonMocks.Store) {
	pub := commonMocks.NewPublisher()
	pub.On("Publish", mock.Anything, "lab.result.plate-reader-1", mock.Anything).Return(nil).Once()
	store := commonMocks.NewStore("lab-data")
	store.On("Put", mock.Anything, mock.Anything, mock.Anything).Return("", nil).Once()
	t.Cleanup(func() {
		pub.AssertExpectations(t)
		store.AssertExpectations(t)
	})
	return pub, store
}

func decodeResult(t *testing.T, msgs []commonMocks.Message) messages.JobResult {
	t.Helper()
	require.Len(t, msgs, 1)
	var r messages.JobResult
	require.NoError(t, json.Unmarshal(msgs[0].Data, &r))
	return r
}

// runDeliveries subscribes, hands each delivery to the consumer in order, and stops.
func runDeliveries(t *testing.T, in Instrument, pub bus.Publisher, store Store, ds ...*commonMocks.Delivery) {
	t.Helper()
	cons := &fakeConsumer{subscribed: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- serveWith(ctx, cons, in, pub, store) }()
	<-cons.subscribed
	for _, d := range ds {
		cons.handler(d)
	}
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	require.True(t, cons.stopped)
}

func TestHandleCommandRunsSingleInstrumentJob(t *testing.T) {
	job := instrument.Job{JobID: "job-1", RunID: "run-1", StepName: "read"}
	in := newPlateReader(t, job)
	pub, store := newResults(t)

	err := handleCommand(context.Background(), in, pub, store, messages.JobCommand{
		JobID:    job.JobID,
		RunID:    job.RunID,
		StepName: job.StepName,
		Device:   "plate-reader-1",
	})

	require.NoError(t, err)
	result := decodeResult(t, pub.Published)
	require.Equal(t, "completed", result.Status)
	require.NotEmpty(t, result.DataRef)
	require.Len(t, store.Objects, 1)
}

func TestServeSingleCommandHappyPath(t *testing.T) {
	job := instrument.Job{JobID: "job-1", RunID: "run-1", StepName: "read"}
	in := newPlateReader(t, job)
	pub, store := newResults(t)
	d := commonMocks.NewDelivery("lab.command.plate-reader-1", commandData(t, job))

	runDeliveries(t, in, pub, store, d)

	require.Equal(t, "acked", d.Disposition())
	require.Equal(t, "completed", decodeResult(t, pub.Published).Status)
	require.Len(t, store.Objects, 1)
}

func TestServeHappyPathMatchesInstrument(t *testing.T) {
	job := instrument.Job{JobID: "job-1", RunID: "run-1", StepName: "read"}
	in := newPlateReader(t, job)
	pub, store := newResults(t)
	d := commonMocks.NewDelivery("lab.command.plate-reader-1", commandData(t, job))

	runDeliveries(t, in, pub, store, d)

	require.Equal(t, "acked", d.Disposition())
	result := decodeResult(t, pub.Published)
	require.Equal(t, "completed", result.Status)
	require.NotEmpty(t, result.DataRef)

	lines := in.Ledger().Lines()
	require.Len(t, lines, 1)
	require.Equal(t, instrument.OutcomeCompleted, lines[0].Outcome)
	require.NotNil(t, lines[0].DataSHA256)
}

func TestServeBusyThenRunsOnRedelivery(t *testing.T) {
	job := instrument.Job{JobID: "job-1", RunID: "run-1", StepName: "read"}
	in := commonMocks.New(t, commonMocks.Options{DeviceID: "plate-reader-1", ProducesData: true}).
		ExpectStates(job, commonMocks.StateRunning).
		ExpectStates(job, commonMocks.StateIdle, commonMocks.StateCompleted).
		ExpectRun(job, instrument.Outcome{JobID: job.JobID, Data: []byte("well,absorbance\n")}, nil)
	pub, store := newResults(t)
	first := commonMocks.NewDelivery("lab.command.plate-reader-1", commandData(t, job))
	second := first.Redeliver()

	runDeliveries(t, in, pub, store, first, second)

	require.Equal(t, "naked", first.Disposition())
	require.Equal(t, busyRetryDelay, first.NakDelay())
	require.Equal(t, "acked", second.Disposition())
	require.Equal(t, uint64(2), second.NumDelivered)
	require.Equal(t, "completed", decodeResult(t, pub.Published).Status)
}

func TestServeBusyOnEveryDelivery(t *testing.T) {
	job := instrument.Job{JobID: "job-1", RunID: "run-1", StepName: "read"}
	in := commonMocks.New(t, commonMocks.Options{DeviceID: "plate-reader-1", ProducesData: true}).
		ExpectStates(job, commonMocks.StateRunning).
		ExpectStates(job, commonMocks.StateRunning)
	pub := commonMocks.NewPublisher()
	store := commonMocks.NewStore("lab-data")
	first := commonMocks.NewDelivery("lab.command.plate-reader-1", commandData(t, job))
	second := first.Redeliver()

	runDeliveries(t, in, pub, store, first, second)

	require.Equal(t, "naked", first.Disposition())
	require.Equal(t, "naked", second.Disposition())
	require.Empty(t, pub.Published)
}
