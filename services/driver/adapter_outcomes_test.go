package main

import (
	"context"
	"errors"
	"fmt"
	"github.com/automata-tech/distributed-systems-interview/services/common/storage"
	"testing"
	"time"

	commonMocks "github.com/automata-tech/distributed-systems-interview/services/common/mocks"
	"github.com/automata-tech/distributed-systems-interview/services/driver/instrument"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestDeliveryOutcomes(t *testing.T) {
	job := instrument.Job{JobID: "job-1", RunID: "run-1", StepName: "read"}
	valid := commandData(t, job)
	ok := instrument.Outcome{JobID: job.JobID, Data: commonMocks.PlateData}
	failed := instrument.Outcome{JobID: job.JobID, Error: "instrument error during read", Retryable: true}
	idleCompleted := []commonMocks.State{commonMocks.StateIdle, commonMocks.StateCompleted}
	busy := fmt.Errorf("%w: plate-reader-1 is busy with job-1", instrument.ErrBusy)
	key := storage.DataKey(job.RunID, job.StepName, job.JobID)
	stored := map[string][]byte{key: commonMocks.PlateData}
	corrupt := map[string][]byte{key: []byte("corrupted")}

	cases := []struct {
		name        string
		data        []byte
		noData      bool
		retryable   bool
		states      []commonMocks.State
		objects     map[string][]byte
		run         *instrument.Outcome
		runErr      error
		putErr      error
		publishErr  error
		disposition string
		nakDelay    time.Duration
		puts        int
		publishes   int
		published   int
		status      string
		wantDataRef bool
	}{
		{name: "5 invalid json", data: []byte("nope"), disposition: "termed"},
		{name: "6 failed outcome", data: valid, retryable: true, states: []commonMocks.State{commonMocks.StateIdle, commonMocks.StateFailed}, run: &failed, disposition: "acked", published: 1, publishes: 1, status: "failed"},
		{name: "7 reconcile disagrees", data: valid, states: []commonMocks.State{commonMocks.StateIdle, commonMocks.StateFailed}, run: &ok, disposition: ""},
		{name: "8 run returns context error", data: valid, states: []commonMocks.State{commonMocks.StateIdle}, run: &instrument.Outcome{}, runErr: context.Canceled, disposition: ""},
		{name: "9 store put fails", data: valid, states: idleCompleted, run: &ok, putErr: errors.New("store down"), disposition: "", puts: 1},
		{name: "10 publish fails", data: valid, states: idleCompleted, run: &ok, publishErr: errors.New("nats down"), disposition: "", puts: 1, publishes: 1},
		{name: "11 redelivery, completed, no data", data: valid, noData: true, states: []commonMocks.State{commonMocks.StateCompleted}, disposition: "acked", published: 1, publishes: 1, status: "completed"},
		{name: "12 redelivery, still running", data: valid, states: []commonMocks.State{commonMocks.StateRunning}, disposition: "naked", nakDelay: busyRetryDelay},
		{name: "13 redelivery, completed with data", data: valid, states: []commonMocks.State{commonMocks.StateCompleted}, objects: stored, disposition: "acked", published: 1, publishes: 1, status: "completed", wantDataRef: true},
		{name: "13b redelivery, completed, data missing", data: valid, states: []commonMocks.State{commonMocks.StateCompleted}, disposition: "acked", published: 1, publishes: 1, status: "data_lost"},
		{name: "13c redelivery, completed, data corrupted", data: valid, states: []commonMocks.State{commonMocks.StateCompleted}, objects: corrupt, disposition: "acked", published: 1, publishes: 1, status: "data_lost"},
		{name: "14 missing job_id", data: []byte(`{"run_id":"run-1","step_name":"read","device":"plate-reader-1"}`), disposition: "termed"},
		{name: "15 missing device", data: []byte(`{"job_id":"job-1","run_id":"run-1","step_name":"read"}`), disposition: "termed"},
		{name: "16 redelivery, previously hung", data: valid, states: []commonMocks.State{commonMocks.StateHung}, disposition: "acked", published: 1, publishes: 1, status: "hung"},
		{name: "17 redelivery, previously failed", data: valid, retryable: true, states: []commonMocks.State{commonMocks.StateFailed}, disposition: "acked", published: 1, publishes: 1, status: "failed"},
		{name: "18 command for another device", data: []byte(`{"job_id":"job-1","run_id":"run-1","step_name":"read","device":"plate-reader-2"}`), disposition: "acked"},
		{name: "19 fresh completed with data", data: valid, states: idleCompleted, run: &ok, disposition: "acked", puts: 1, published: 1, publishes: 1, status: "completed", wantDataRef: true},
		{name: "20 run returns busy error", data: valid, states: []commonMocks.State{commonMocks.StateIdle}, run: &instrument.Outcome{}, runErr: busy, disposition: "naked", nakDelay: busyRetryDelay},
		{name: "21 run returns unexpected error", data: valid, states: []commonMocks.State{commonMocks.StateIdle}, run: &instrument.Outcome{}, runErr: errors.New("boom"), disposition: ""},
		{name: "22 replay completed no data, publish fails", data: valid, noData: true, states: []commonMocks.State{commonMocks.StateCompleted}, publishErr: errors.New("nats down"), disposition: "", publishes: 1},
		{name: "23 replay failed, publish fails", data: valid, states: []commonMocks.State{commonMocks.StateFailed}, publishErr: errors.New("nats down"), disposition: "", publishes: 1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := commonMocks.New(t, commonMocks.Options{DeviceID: "plate-reader-1", ProducesData: !tc.noData, FailuresRetryable: tc.retryable})
			if len(tc.states) > 0 {
				in.ExpectStates(job, tc.states...)
			}
			if tc.run != nil {
				in.ExpectRun(job, *tc.run, tc.runErr)
			}
			pub := commonMocks.NewPublisher()
			pub.On("Publish", mock.Anything, mock.Anything, mock.Anything).Return(tc.publishErr).Maybe()
			store := commonMocks.NewStore("lab-data")
			for k, v := range tc.objects {
				store.Objects[k] = v
			}
			store.On("Put", mock.Anything, mock.Anything, mock.Anything).Return("", tc.putErr).Maybe()
			d := commonMocks.NewDelivery("lab.command.plate-reader-1", tc.data)

			runDeliveries(t, in, pub, store, d)

			require.Equal(t, tc.disposition, d.Disposition())
			require.Equal(t, tc.nakDelay, d.NakDelay())
			require.Len(t, pub.Published, tc.published)
			pub.AssertNumberOfCalls(t, "Publish", tc.publishes)
			store.AssertNumberOfCalls(t, "Put", tc.puts)
			if tc.published == 1 {
				r := decodeResult(t, pub.Published)
				require.Equal(t, tc.status, r.Status)
				require.Equal(t, tc.retryable, r.Retryable)
				if tc.wantDataRef {
					require.Equal(t, store.Ref(key), r.DataRef)
				} else {
					require.Empty(t, r.DataRef)
				}
			}
		})
	}
}
