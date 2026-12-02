package main

import (
	"context"
	"errors"
	"testing"

	"github.com/automata-tech/distributed-systems-interview/services/driver/instrument"
	"github.com/automata-tech/distributed-systems-interview/services/driver/instrument/mocks"
	driverMocks "github.com/automata-tech/distributed-systems-interview/services/driver/mocks"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestDeliveryOutcomes(t *testing.T) {
	job := instrument.Job{JobID: "job-1", RunID: "run-1", StepName: "read"}
	valid := commandData(t, job)
	ok := instrument.Outcome{JobID: job.JobID, Data: []byte("well,absorbance\n")}
	failed := instrument.Outcome{JobID: job.JobID, Error: "instrument error during read", Retryable: true}
	idleCompleted := []mocks.State{mocks.StateIdle, mocks.StateCompleted}

	cases := []struct {
		name        string
		data        []byte
		noData      bool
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
		{name: "9 store put fails", data: valid, states: idleCompleted, run: &ok, putErr: errors.New("store down")},
		{name: "10 publish fails", data: valid, states: idleCompleted, run: &ok, publishErr: errors.New("nats down")},
		{name: "11 redelivery, completed, no data", data: valid, noData: true, states: []mocks.State{mocks.StateCompleted}, disposition: "acked", published: 1},
		{name: "12 redelivery, still running", data: valid, states: []mocks.State{mocks.StateRunning}, disposition: "naked"},
		{name: "13 redelivery, completed with data", data: valid, states: []mocks.State{mocks.StateCompleted}, disposition: ""},
		{name: "14 missing job_id", data: []byte(`{"run_id":"run-1","step_name":"read","device":"plate-reader-1"}`), disposition: "termed"},
		{name: "15 missing device", data: []byte(`{"job_id":"job-1","run_id":"run-1","step_name":"read"}`), disposition: "termed"},
		{name: "16 redelivery, previously hung", data: valid, states: []mocks.State{mocks.StateHung}, disposition: ""},
		{name: "17 redelivery, previously failed", data: valid, states: []mocks.State{mocks.StateFailed}, disposition: "acked", published: 1},
		{name: "18 command for another device", data: []byte(`{"job_id":"job-1","run_id":"run-1","step_name":"read","device":"plate-reader-2"}`), disposition: "acked"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := mocks.New(t, mocks.Options{DeviceID: "plate-reader-1", ProducesData: !tc.noData})
			if len(tc.states) > 0 {
				in.ExpectStates(job, tc.states...)
			}
			if tc.run != nil {
				in.ExpectRun(job, *tc.run, tc.runErr)
			}
			pub := driverMocks.NewJetStream()
			pub.On("Publish", mock.Anything, mock.Anything, mock.Anything).Return(tc.publishErr).Maybe()
			store := driverMocks.NewStore("lab-data")
			store.On("Put", mock.Anything, mock.Anything, mock.Anything).Return("", tc.putErr).Maybe()
			d := driverMocks.NewDelivery("lab.command.plate-reader-1", tc.data)

			runDeliveries(t, in, pub, store, d)

			require.Equal(t, tc.disposition, d.Disposition())
			require.Len(t, pub.Published, tc.published)
		})
	}
}
