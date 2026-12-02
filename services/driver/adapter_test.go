package main

import (
	"context"
	"encoding/json"
	"errors"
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

func deliverOnce(t *testing.T, in Instrument, pub Publisher, store Store, data []byte) *driverMocks.Delivery {
	t.Helper()
	cons := &fakeConsumer{subscribed: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- serveWith(ctx, cons, in, pub, store) }()
	<-cons.subscribed
	d := driverMocks.NewDelivery("lab.command.plate-reader-1", data)
	cons.handler(d)
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	return d
}

func TestDeliveryOutcomes(t *testing.T) {
	job := instrument.Job{JobID: "job-1", RunID: "run-1", StepName: "read"}
	valid := commandData(t, job)
	ok := instrument.Outcome{JobID: job.JobID, Data: []byte("well,absorbance\n")}
	failed := instrument.Outcome{JobID: job.JobID, Error: "instrument error during read", Retryable: true}

	cases := []struct {
		name        string
		data        []byte
		states      []mocks.State
		run         *instrument.Outcome
		runErr      error
		putErr      error
		publishErr  error
		disposition string
		published   int
	}{
		{name: "5 invalid json", data: []byte("nope"), disposition: "termed"},
		{name: "6 failed outcome", data: valid, states: []mocks.State{mocks.StateIdle, mocks.StateFailed}, run: &failed, disposition: "acked", published: 1},
		{name: "7 reconcile disagrees", data: valid, states: []mocks.State{mocks.StateIdle, mocks.StateFailed}, run: &ok},
		{name: "8 ctx ends during run", data: valid, states: []mocks.State{mocks.StateIdle}, run: &instrument.Outcome{}, runErr: context.Canceled},
		{name: "9 store put fails", data: valid, states: []mocks.State{mocks.StateIdle, mocks.StateCompleted}, run: &ok, putErr: errors.New("store down")},
		{name: "10 publish fails", data: valid, states: []mocks.State{mocks.StateIdle, mocks.StateCompleted}, run: &ok, publishErr: errors.New("nats down")},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := mocks.New(t, mocks.Options{DeviceID: "plate-reader-1", ProducesData: true})
			if len(tc.states) > 0 {
				in.ExpectStates(job, tc.states...)
			}
			if tc.run != nil {
				in.ExpectRun(job, *tc.run, tc.runErr)
			}
			pub := driverMocks.NewJetStream("LAB_RESULTS")
			pub.On("Publish", mock.Anything, mock.Anything, mock.Anything).Return(tc.publishErr).Maybe()
			store := driverMocks.NewStore("lab-data")
			store.On("Put", mock.Anything, mock.Anything, mock.Anything).Return("", tc.putErr).Maybe()

			d := deliverOnce(t, in, pub, store, tc.data)

			require.Equal(t, tc.disposition, d.Disposition())
			require.Len(t, pub.Published, tc.published)
		})
	}
}
