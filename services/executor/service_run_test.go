package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/automata-tech/distributed-systems-interview/services/common/messages"
	commonMocks "github.com/automata-tech/distributed-systems-interview/services/common/mocks"
)

func TestStartRunOutcomes(t *testing.T) {
	dbDown := errors.New("db down")
	natsDown := errors.New("nats down")

	read := stepRow{Name: "read", DeviceID: "plate-reader-1", DependsOn: []string{}, Status: StepPending}
	shake := stepRow{Name: "shake", DeviceID: "liquid-handler-1", DependsOn: []string{}, Status: StepPending}
	read2 := stepRow{Name: "read2", DeviceID: "plate-reader-1", DependsOn: []string{}, Status: StepPending}
	after := stepRow{Name: "after", DeviceID: "incubator-1", DependsOn: []string{"read"}, Status: StepPending}
	readRunning := stepRow{Name: "read", DeviceID: "plate-reader-1", DependsOn: []string{}, Status: StepRunning}

	cases := []struct {
		name         string
		runID        string // default "run-1"
		runStatus    string
		steps        []stepRow
		runErr       error
		applyErr     error
		publishErr   error
		wantErr      error
		wantRun      string
		wantSteps    map[string]string
		wantSubjects []string
	}{
		{name: "run already running, ready step dispatched", runStatus: RunRunning, steps: []stepRow{read},
			wantRun: RunRunning, wantSteps: map[string]string{"read": StepRunning},
			wantSubjects: []string{"lab.command.plate-reader-1"}},
		{name: "run completed, nothing dispatched", runStatus: RunCompleted, steps: []stepRow{read},
			wantRun: RunCompleted, wantSteps: map[string]string{"read": StepPending}},
		{name: "run not found", runID: "run-x", runStatus: RunPending, steps: []stepRow{read},
			wantErr: ErrRunNotFound, wantRun: RunPending, wantSteps: map[string]string{"read": StepPending}},
		{name: "one ready step", runStatus: RunPending, steps: []stepRow{read},
			wantRun: RunRunning, wantSteps: map[string]string{"read": StepRunning},
			wantSubjects: []string{"lab.command.plate-reader-1"}},
		{name: "two devices start together", runStatus: RunPending, steps: []stepRow{read, shake},
			wantRun: RunRunning, wantSteps: map[string]string{"read": StepRunning, "shake": StepRunning},
			wantSubjects: []string{"lab.command.plate-reader-1", "lab.command.liquid-handler-1"}},
		{name: "same device runs one at a time", runStatus: RunPending, steps: []stepRow{read, read2},
			wantRun: RunRunning, wantSteps: map[string]string{"read": StepRunning, "read2": StepPending},
			wantSubjects: []string{"lab.command.plate-reader-1"}},
		{name: "dependency not complete", runStatus: RunPending, steps: []stepRow{read, after},
			wantRun: RunRunning, wantSteps: map[string]string{"read": StepRunning, "after": StepPending},
			wantSubjects: []string{"lab.command.plate-reader-1"}},
		{name: "run already running, step left alone", runStatus: RunRunning, steps: []stepRow{readRunning},
			wantRun: RunRunning, wantSteps: map[string]string{"read": StepRunning}},
		{name: "run status update fails", runStatus: RunPending, steps: []stepRow{read},
			runErr: dbDown, wantErr: dbDown, wantRun: RunPending, wantSteps: map[string]string{"read": StepPending}},
		{name: "decision not recorded, nothing published", runStatus: RunPending, steps: []stepRow{read},
			applyErr: dbDown, wantErr: dbDown, wantRun: RunRunning, wantSteps: map[string]string{"read": StepPending}},
		{name: "publish fails, step stays running for the relay", runStatus: RunPending, steps: []stepRow{read},
			publishErr: natsDown, wantErr: natsDown, wantRun: RunRunning, wantSteps: map[string]string{"read": StepRunning}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runID := tc.runID
			if runID == "" {
				runID = "run-1"
			}
			repo := &fakeRepo{
				run: runRow{ID: "run-1", Status: tc.runStatus}, steps: tc.steps,
				runErr: tc.runErr, applyErr: tc.applyErr,
			}
			pub := commonMocks.NewPublisher()
			pub.On("Publish", mock.Anything, mock.Anything, mock.Anything).Return(tc.publishErr).Maybe()
			ex := &Executor{repo: repo, pub: pub}

			_, err := ex.StartRun(context.Background(), runID)
			if err == nil {
				err = ex.dispatchPending(context.Background())
			}

			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.wantRun, repo.run.Status)
			for _, s := range repo.steps {
				require.Equal(t, tc.wantSteps[s.Name], s.Status, "step %s", s.Name)
			}
			var subjects []string
			for _, m := range pub.Published {
				subjects = append(subjects, m.Subject)
			}
			require.Equal(t, tc.wantSubjects, subjects)
		})
	}
}

func TestCancelRunOutcomes(t *testing.T) {
	dbDown := errors.New("db down")

	read := stepRow{Name: "read", DeviceID: "plate-reader-1", DependsOn: []string{}, Status: StepRunning}
	shake := stepRow{Name: "shake", DeviceID: "liquid-handler-1", DependsOn: []string{}, Status: StepPending}
	prep := stepRow{Name: "prep", DeviceID: "liquid-handler-1", DependsOn: []string{}, Status: StepCompleted}

	cases := []struct {
		name       string
		runStatus  string
		steps      []stepRow
		cancelErr  error
		wantErr    error
		wantCalled bool
		wantRun    string
		wantSteps  map[string]string
	}{
		{name: "pending run, nothing started", runStatus: RunPending, steps: []stepRow{shake},
			wantCalled: true, wantRun: RunCancelled, wantSteps: map[string]string{"shake": StepCancelled}},
		{name: "running run cancels running and pending steps", runStatus: RunRunning, steps: []stepRow{read, shake},
			wantCalled: true, wantRun: RunCancelled, wantSteps: map[string]string{"read": StepCancelled, "shake": StepCancelled}},
		{name: "completed step is kept", runStatus: RunRunning, steps: []stepRow{prep, shake},
			wantCalled: true, wantRun: RunCancelled, wantSteps: map[string]string{"prep": StepCompleted, "shake": StepCancelled}},
		{name: "completed run is unchanged", runStatus: RunCompleted, steps: []stepRow{prep},
			wantRun: RunCompleted, wantSteps: map[string]string{"prep": StepCompleted}},
		{name: "failed run is unchanged", runStatus: RunFailed, steps: []stepRow{prep},
			wantRun: RunFailed, wantSteps: map[string]string{"prep": StepCompleted}},
		{name: "cancelled run is unchanged", runStatus: RunCancelled, steps: []stepRow{shake},
			wantRun: RunCancelled, wantSteps: map[string]string{"shake": StepPending}},
		{name: "repo error leaves run unchanged", runStatus: RunRunning, steps: []stepRow{read},
			cancelErr: dbDown, wantErr: dbDown, wantCalled: true,
			wantRun: RunRunning, wantSteps: map[string]string{"read": StepRunning}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			repo := &fakeRepo{
				run:       runRow{ID: "run-1", Status: tc.runStatus},
				steps:     tc.steps,
				cancelErr: tc.cancelErr,
			}
			pub := commonMocks.NewPublisher()
			pub.On("Publish", mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			ex := &Executor{repo: repo, pub: pub}

			rv, err := ex.CancelRun(context.Background(), "run-1")

			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.wantRun, rv.Status)
			}
			require.Equal(t, tc.wantCalled, repo.cancelCalls > 0)
			require.Equal(t, tc.wantRun, repo.run.Status)
			for _, s := range repo.steps {
				require.Equal(t, tc.wantSteps[s.Name], s.Status, "step %s", s.Name)
			}
			require.Empty(t, pub.Published, "cancel must not publish any command")
		})
	}
}

func TestCancelRunUnknownRun(t *testing.T) {
	repo := &fakeRepo{run: runRow{ID: "run-1", Status: RunRunning}}
	ex := &Executor{repo: repo, pub: commonMocks.NewPublisher()}

	_, err := ex.CancelRun(context.Background(), "run-x")

	require.ErrorIs(t, err, ErrRunNotFound)
	require.Zero(t, repo.cancelCalls)
}

func TestLateResultAfterCancelChangesNothing(t *testing.T) {
	read := stepRow{Name: "read", DeviceID: "plate-reader-1", DependsOn: []string{}, Status: StepRunning}
	repo := &fakeRepo{run: runRow{ID: "run-1", Status: RunRunning}, steps: []stepRow{read}}
	pub := commonMocks.NewPublisher()
	pub.On("Publish", mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	ex := &Executor{repo: repo, pub: pub}

	_, err := ex.CancelRun(context.Background(), "run-1")
	require.NoError(t, err)

	ref := "s3://lab-data/runs/run-1/steps/read/run-1-read"
	data, err := json.Marshal(messages.JobResult{
		JobID: "run-1-read", RunID: "run-1", StepName: "read", Device: "plate-reader-1",
		Status: messages.StatusCompleted, DataRef: ref,
	})
	require.NoError(t, err)
	require.NoError(t, ex.handleResult(context.Background(), data))

	require.Equal(t, RunCancelled, repo.run.Status)
	require.Equal(t, StepCancelled, repo.steps[0].Status)
	require.Nil(t, repo.steps[0].DataRef, "a late result must not record data")
	require.Empty(t, pub.Published)
}

func TestDispatchAfterCancelDoesNotPublish(t *testing.T) {
	shake := stepRow{Name: "shake", DeviceID: "liquid-handler-1", DependsOn: []string{}, Status: StepPending}
	repo := &fakeRepo{run: runRow{ID: "run-1", Status: RunPending}, steps: []stepRow{shake}}
	pub := commonMocks.NewPublisher()
	pub.On("Publish", mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	ex := &Executor{repo: repo, pub: pub}

	_, err := ex.CancelRun(context.Background(), "run-1")
	require.NoError(t, err)

	require.NoError(t, ex.advance(context.Background(), "run-1"))

	require.Equal(t, StepCancelled, repo.steps[0].Status)
	require.Empty(t, pub.Published)
}

func TestCancelClearsUnsentCommands(t *testing.T) {
	read := stepRow{Name: "read", DeviceID: "plate-reader-1", DependsOn: []string{}, Status: StepPending}
	repo := &fakeRepo{run: runRow{ID: "run-1", Status: RunPending}, steps: []stepRow{read}}
	pub := commonMocks.NewPublisher()
	pub.On("Publish", mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	ex := &Executor{repo: repo, pub: pub}

	_, err := ex.StartRun(context.Background(), "run-1")
	require.NoError(t, err)
	require.Len(t, repo.pending, 1, "the start is recorded but not yet sent")

	_, err = ex.CancelRun(context.Background(), "run-1")
	require.NoError(t, err)
	require.NoError(t, ex.dispatchPending(context.Background()))

	require.Empty(t, repo.pending)
	require.Empty(t, pub.Published, "a cancelled step's command is never sent")
}

func TestStaleAttemptResultIsIgnored(t *testing.T) {
	read := stepRow{Name: "read", DeviceID: "plate-reader-1", DependsOn: []string{}, Status: StepRunning, Attempts: 2}
	repo := &fakeRepo{run: runRow{ID: "run-1", Status: RunRunning}, steps: []stepRow{read}}
	pub := commonMocks.NewPublisher()
	pub.On("Publish", mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	ex := &Executor{repo: repo, pub: pub}

	data, err := json.Marshal(messages.JobResult{
		JobID: "run-1-read-1", RunID: "run-1", StepName: "read", Device: "plate-reader-1",
		Status: messages.StatusCompleted, Attempt: 1,
	})
	require.NoError(t, err)
	require.NoError(t, ex.handleResult(context.Background(), data))

	require.Equal(t, StepRunning, repo.steps[0].Status, "attempt 1 is superseded by attempt 2")
	require.Equal(t, RunRunning, repo.run.Status)
}

func retryResult(status string, attempt int, retryable bool) []byte {
	data, _ := json.Marshal(messages.JobResult{
		JobID: fmt.Sprintf("run-1-read-%d", attempt), RunID: "run-1", StepName: "read", Device: "plate-reader-1",
		Status: status, Error: "instrument error during read", Retryable: retryable, Attempt: attempt,
	})
	return data
}

func TestRetryableFailureWaitsThenStartsNextAttempt(t *testing.T) {
	for _, status := range []string{messages.StatusFailed, messages.StatusHung} {
		t.Run(status, func(t *testing.T) {
			read := stepRow{Name: "read", DeviceID: "plate-reader-1", DependsOn: []string{}, Status: StepRunning, Attempts: 1}
			repo := &fakeRepo{run: runRow{ID: "run-1", Status: RunRunning}, steps: []stepRow{read}}
			pub := commonMocks.NewPublisher()
			pub.On("Publish", mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			ex := &Executor{repo: repo, pub: pub}

			require.NoError(t, ex.handleResult(context.Background(), retryResult(status, 1, true)))
			require.NoError(t, ex.dispatchPending(context.Background()))

			require.Equal(t, StepPending, repo.steps[0].Status, "the step waits, visibly pending")
			require.NotNil(t, repo.steps[0].RetryAt)
			require.Equal(t, 1, repo.steps[0].Attempts, "nothing has started yet")
			require.Equal(t, RunRunning, repo.run.Status, "a waiting retry keeps the run going")
			require.Empty(t, pub.Published)

			past := time.Now().Add(-time.Second)
			repo.steps[0].RetryAt = &past
			require.NoError(t, ex.advanceDue(context.Background()))
			require.NoError(t, ex.dispatchPending(context.Background()))

			require.Equal(t, 2, repo.steps[0].Attempts)
			require.Equal(t, StepRunning, repo.steps[0].Status)
			require.Len(t, pub.Published, 1)
			var cmd messages.JobCommand
			require.NoError(t, json.Unmarshal(pub.Published[0].Data, &cmd))
			require.Equal(t, messages.JobCommand{JobID: "run-1-read-2", RunID: "run-1", StepName: "read", Device: "plate-reader-1", Attempt: 2}, cmd)
		})
	}
}

func TestRetryLimitFailsTheRun(t *testing.T) {
	read := stepRow{Name: "read", DeviceID: "plate-reader-1", DependsOn: []string{}, Status: StepRunning, Attempts: maxAttempts}
	repo := &fakeRepo{run: runRow{ID: "run-1", Status: RunRunning}, steps: []stepRow{read}}
	pub := commonMocks.NewPublisher()
	pub.On("Publish", mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	ex := &Executor{repo: repo, pub: pub}

	require.NoError(t, ex.handleResult(context.Background(), retryResult(messages.StatusFailed, maxAttempts, true)))
	require.NoError(t, ex.dispatchPending(context.Background()))

	require.Equal(t, StepFailed, repo.steps[0].Status)
	require.Equal(t, RunFailed, repo.run.Status)
	require.Empty(t, pub.Published)
}

func TestNonRetryableFailureFailsTheRun(t *testing.T) {
	read := stepRow{Name: "read", DeviceID: "liquid-handler-1", DependsOn: []string{}, Status: StepRunning, Attempts: 1}
	repo := &fakeRepo{run: runRow{ID: "run-1", Status: RunRunning}, steps: []stepRow{read}}
	pub := commonMocks.NewPublisher()
	pub.On("Publish", mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	ex := &Executor{repo: repo, pub: pub}

	require.NoError(t, ex.handleResult(context.Background(), retryResult(messages.StatusFailed, 1, false)))

	require.Equal(t, StepFailed, repo.steps[0].Status)
	require.Equal(t, RunFailed, repo.run.Status)
}

func TestCancelDuringRetryPublishesNothing(t *testing.T) {
	read := stepRow{Name: "read", DeviceID: "plate-reader-1", DependsOn: []string{}, Status: StepRunning, Attempts: 1}
	repo := &fakeRepo{run: runRow{ID: "run-1", Status: RunRunning}, steps: []stepRow{read}}
	pub := commonMocks.NewPublisher()
	pub.On("Publish", mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	ex := &Executor{repo: repo, pub: pub}

	require.NoError(t, ex.handleResult(context.Background(), retryResult(messages.StatusFailed, 1, true)))
	_, err := ex.CancelRun(context.Background(), "run-1")
	require.NoError(t, err)
	require.NoError(t, ex.dispatchPending(context.Background()))

	require.Equal(t, StepCancelled, repo.steps[0].Status)
	require.Empty(t, pub.Published, "a cancelled run never sends its retry")
}
