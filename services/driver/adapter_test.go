package main

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/automata-tech/distributed-systems-interview/services/driver/instrument"
	"github.com/automata-tech/distributed-systems-interview/services/driver/instrument/mocks"
	driverMocks "github.com/automata-tech/distributed-systems-interview/services/driver/mocks"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

type fakeConsumer struct {
	handler    func(Delivery)
	subscribed chan struct{}
	stopped    bool
}

func (f *fakeConsumer) Consume(handler func(Delivery)) (func(), error) {
	f.handler = handler
	close(f.subscribed)
	return func() { f.stopped = true }, nil
}

func commandData(t *testing.T, job instrument.Job) []byte {
	t.Helper()
	data, err := json.Marshal(JobCommand{JobID: job.JobID, RunID: job.RunID, StepName: job.StepName, Device: "plate-reader-1"})
	require.NoError(t, err)
	return data
}

func TestHandleCommandRunsSingleInstrumentJob(t *testing.T) {
	job := instrument.Job{JobID: "job-1", RunID: "run-1", StepName: "read"}
	in := mocks.New(t, mocks.Options{DeviceID: "plate-reader-1", ProducesData: true}).
		ExpectStates(job, mocks.StateIdle, mocks.StateCompleted).
		ExpectRun(job, instrument.Outcome{JobID: job.JobID, Data: []byte("well,absorbance\n")}, nil)
	pub := driverMocks.NewJetStream("LAB_RESULTS")
	pub.On("Publish", mock.Anything, "lab.result.plate-reader-1", mock.Anything).Return(nil).Once()
	store := driverMocks.NewStore("lab-data")
	store.On("Put", mock.Anything, mock.Anything, mock.Anything).Return("", nil).Once()

	err := handleCommand(context.Background(), in, pub, store, JobCommand{
		JobID:    job.JobID,
		RunID:    job.RunID,
		StepName: job.StepName,
		Device:   "plate-reader-1",
	})

	require.NoError(t, err)
	require.Len(t, pub.Published, 1)
	var result struct {
		Status  string `json:"status"`
		DataRef string `json:"data_ref"`
	}
	require.NoError(t, json.Unmarshal(pub.Published[0].Data, &result))
	require.Equal(t, "completed", result.Status)
	require.NotEmpty(t, result.DataRef)
	require.Len(t, store.Objects, 1)
	store.AssertExpectations(t)
	pub.AssertExpectations(t)
}

func TestServeSingleCommandHappyPath(t *testing.T) {
	job := instrument.Job{JobID: "job-1", RunID: "run-1", StepName: "read"}
	in := mocks.New(t, mocks.Options{DeviceID: "plate-reader-1", ProducesData: true}).
		ExpectStates(job, mocks.StateIdle, mocks.StateCompleted).
		ExpectRun(job, instrument.Outcome{JobID: job.JobID, Data: []byte("well,absorbance\n")}, nil)
	pub := driverMocks.NewJetStream("LAB_RESULTS")
	pub.On("Publish", mock.Anything, "lab.result.plate-reader-1", mock.Anything).Return(nil).Once()
	store := driverMocks.NewStore("lab-data")
	store.On("Put", mock.Anything, mock.Anything, mock.Anything).Return("", nil).Once()
	cons := &fakeConsumer{subscribed: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)

	go func() { done <- serveWith(ctx, cons, in, pub, store) }()
	<-cons.subscribed

	d := driverMocks.NewDelivery("lab.command.plate-reader-1", commandData(t, job))
	cons.handler(d)

	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	require.True(t, cons.stopped)
	require.Equal(t, "acked", d.Disposition())
	require.Len(t, pub.Published, 1)
	var result JobResult
	require.NoError(t, json.Unmarshal(pub.Published[0].Data, &result))
	require.Equal(t, "completed", result.Status)
	require.Len(t, store.Objects, 1)
	pub.AssertExpectations(t)
	store.AssertExpectations(t)
}

func TestServeHappyPathMatchesInstrument(t *testing.T) {
	job := instrument.Job{JobID: "job-1", RunID: "run-1", StepName: "read"}
	in := mocks.New(t, mocks.Options{DeviceID: "plate-reader-1", ProducesData: true}).
		ExpectStates(job, mocks.StateIdle, mocks.StateCompleted).
		ExpectRun(job, instrument.Outcome{JobID: job.JobID, Data: []byte("well,absorbance\n")}, nil)
	pub := driverMocks.NewJetStream("LAB_RESULTS")
	pub.On("Publish", mock.Anything, "lab.result.plate-reader-1", mock.Anything).Return(nil).Once()
	store := driverMocks.NewStore("lab-data")
	store.On("Put", mock.Anything, mock.Anything, mock.Anything).Return("", nil).Once()
	cons := &fakeConsumer{subscribed: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)

	go func() { done <- serveWith(ctx, cons, in, pub, store) }()
	<-cons.subscribed

	d := driverMocks.NewDelivery("lab.command.plate-reader-1", commandData(t, job))
	cons.handler(d)

	cancel()
	require.ErrorIs(t, <-done, context.Canceled)

	require.Equal(t, "acked", d.Disposition())
	require.Len(t, pub.Published, 1)
	var result JobResult
	require.NoError(t, json.Unmarshal(pub.Published[0].Data, &result))
	require.Equal(t, "completed", result.Status)
	require.NotEmpty(t, result.DataRef)
	require.Len(t, store.Objects, 1)

	lines := in.Ledger().Lines()
	require.Len(t, lines, 1)
	require.Equal(t, instrument.OutcomeCompleted, lines[0].Outcome)
	require.NotNil(t, lines[0].DataSHA256)

	pub.AssertExpectations(t)
	store.AssertExpectations(t)
}

func TestServeBusyThenRunsOnRedelivery(t *testing.T) {
	job := instrument.Job{JobID: "job-1", RunID: "run-1", StepName: "read"}
	in := mocks.New(t, mocks.Options{DeviceID: "plate-reader-1", ProducesData: true}).
		ExpectStates(job, mocks.StateRunning).
		ExpectStates(job, mocks.StateIdle, mocks.StateCompleted).
		ExpectRun(job, instrument.Outcome{JobID: job.JobID, Data: []byte("well,absorbance\n")}, nil)
	pub := driverMocks.NewJetStream("LAB_RESULTS")
	pub.On("Publish", mock.Anything, "lab.result.plate-reader-1", mock.Anything).Return(nil).Once()
	store := driverMocks.NewStore("lab-data")
	store.On("Put", mock.Anything, mock.Anything, mock.Anything).Return("", nil).Once()
	cons := &fakeConsumer{subscribed: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)

	go func() { done <- serveWith(ctx, cons, in, pub, store) }()
	<-cons.subscribed

	first := driverMocks.NewDelivery("lab.command.plate-reader-1", commandData(t, job))
	cons.handler(first)
	require.Equal(t, "naked", first.Disposition())
	require.Equal(t, busyRetryDelay, first.NakDelay())
	require.Empty(t, pub.Published)

	second := first.Redeliver()
	cons.handler(second)
	require.Equal(t, "acked", second.Disposition())
	require.Equal(t, uint64(2), second.NumDelivered)

	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	require.Len(t, pub.Published, 1)
	var result JobResult
	require.NoError(t, json.Unmarshal(pub.Published[0].Data, &result))
	require.Equal(t, "completed", result.Status)
	in.AssertExpectations(t)
	pub.AssertExpectations(t)
	store.AssertExpectations(t)
}
