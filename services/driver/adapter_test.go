package main

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/automata-tech/distributed-systems-interview/services/driver/instrument"
	"github.com/automata-tech/distributed-systems-interview/services/driver/instrument/mocks"
	driverMocks "github.com/automata-tech/distributed-systems-interview/services/driver/mocks"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

type fakeSub struct {
	subject      string
	cb           nats.MsgHandler
	subscribed   chan struct{}
	unsubscribed bool
}

func (f *fakeSub) Subscribe(subject string, cb nats.MsgHandler) (unsubscriber, error) {
	f.subject = subject
	f.cb = cb
	close(f.subscribed)
	return f, nil
}

func (f *fakeSub) Unsubscribe() error {
	f.unsubscribed = true
	return nil
}

func TestHandleCommandRunsSingleInstrumentJob(t *testing.T) {
	job := instrument.Job{JobID: "job-1", RunID: "run-1", StepName: "read"}
	in := mocks.New(t, mocks.Options{DeviceID: "plate-reader-1", ProducesData: true}).
		ExpectStates(job, mocks.StateIdle, mocks.StateCompleted).
		ExpectRun(job, instrument.Outcome{JobID: job.JobID, Data: []byte("well,absorbance\n")}, nil)
	pub := driverMocks.NewNATSPublisher()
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
	require.Len(t, pub.Messages, 1)
	var result struct {
		Status  string `json:"status"`
		DataRef string `json:"data_ref"`
	}
	require.NoError(t, json.Unmarshal(pub.Messages[0].Data, &result))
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
	pub := driverMocks.NewNATSPublisher()
	pub.On("Publish", mock.Anything, "lab.result.plate-reader-1", mock.Anything).Return(nil).Once()
	store := driverMocks.NewStore("lab-data")
	store.On("Put", mock.Anything, mock.Anything, mock.Anything).Return("", nil).Once()
	sub := &fakeSub{subscribed: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)

	go func() { done <- serveWith(ctx, sub, "lab.command.plate-reader-1", in, pub, store) }()
	<-sub.subscribed

	data, err := json.Marshal(JobCommand{JobID: job.JobID, RunID: job.RunID, StepName: job.StepName, Device: "plate-reader-1"})
	require.NoError(t, err)
	sub.cb(&nats.Msg{Subject: "lab.command.plate-reader-1", Data: data})

	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	require.Equal(t, "lab.command.plate-reader-1", sub.subject)
	require.True(t, sub.unsubscribed)
	require.Len(t, pub.Messages, 1)
	var result JobResult
	require.NoError(t, json.Unmarshal(pub.Messages[0].Data, &result))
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
	pub := driverMocks.NewNATSPublisher()
	pub.On("Publish", mock.Anything, "lab.result.plate-reader-1", mock.Anything).Return(nil).Once()
	store := driverMocks.NewStore("lab-data")
	store.On("Put", mock.Anything, mock.Anything, mock.Anything).Return("", nil).Once()
	sub := &fakeSub{subscribed: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)

	go func() { done <- serveWith(ctx, sub, "lab.command.plate-reader-1", in, pub, store) }()
	<-sub.subscribed

	data, err := json.Marshal(JobCommand{JobID: job.JobID, RunID: job.RunID, StepName: job.StepName, Device: "plate-reader-1"})
	require.NoError(t, err)
	sub.cb(&nats.Msg{Subject: "lab.command.plate-reader-1", Data: data})

	cancel()
	require.ErrorIs(t, <-done, context.Canceled)

	require.Len(t, pub.Messages, 1)
	var result JobResult
	require.NoError(t, json.Unmarshal(pub.Messages[0].Data, &result))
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
