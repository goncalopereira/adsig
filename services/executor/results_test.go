package main

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/automata-tech/distributed-systems-interview/services/common/messages"
	commonMocks "github.com/automata-tech/distributed-systems-interview/services/common/mocks"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// stepField returns a step's data_ref and error, or "" if it has none.
func stepField(repo *fakeRepo, name string) (dataRef, errMsg string) {
	for _, s := range repo.steps {
		if s.Name == name {
			if s.DataRef != nil {
				dataRef = *s.DataRef
			}
			if s.Error != nil {
				errMsg = *s.Error
			}
		}
	}
	return dataRef, errMsg
}

func TestResultOutcomes(t *testing.T) {
	dbDown := errors.New("db down")
	const readRef = "s3://lab-data/runs/run-1/steps/read/run-1-read"

	read := stepRow{Name: "read", DeviceID: "plate-reader-1", DependsOn: []string{}, Status: StepRunning}
	readDone := stepRow{Name: "read", DeviceID: "plate-reader-1", DependsOn: []string{}, Status: StepCompleted}
	prepare := stepRow{Name: "prepare", DeviceID: "liquid-handler-1", DependsOn: []string{}, Status: StepRunning}
	pipette := stepRow{Name: "pipette", DeviceID: "liquid-handler-1", DependsOn: []string{"prepare"}, Status: StepPending}
	after := stepRow{Name: "after", DeviceID: "liquid-handler-1", DependsOn: []string{"read"}, Status: StepPending}

	result := func(status, step string) messages.JobResult {
		return messages.JobResult{JobID: "run-1-" + step, RunID: "run-1", StepName: step, Device: "plate-reader-1", Status: status}
	}

	cases := []struct {
		name         string
		runStatus    string
		steps        []stepRow
		result       messages.JobResult
		raw          []byte // used instead of result when set
		resultErr    error
		wantErr      error
		wantRun      string
		wantSteps    map[string]string
		wantDataRef  string
		wantError    string
		wantSubjects []string
	}{
		{name: "completed with data", runStatus: RunRunning, steps: []stepRow{read},
			result: func() messages.JobResult {
				r := result(messages.StatusCompleted, "read")
				r.DataRef = readRef
				return r
			}(),
			wantRun: RunCompleted, wantSteps: map[string]string{"read": StepCompleted}, wantDataRef: readRef},
		{name: "failed", runStatus: RunRunning, steps: []stepRow{read},
			result: func() messages.JobResult {
				r := result(messages.StatusFailed, "read")
				r.Error = "instrument error during read"
				return r
			}(),
			wantRun: RunFailed, wantSteps: map[string]string{"read": StepFailed}, wantError: "instrument error during read"},
		{name: "hung becomes failed", runStatus: RunRunning, steps: []stepRow{read},
			result: func() messages.JobResult {
				r := result(messages.StatusHung, "read")
				r.Error = "instrument hung"
				return r
			}(),
			wantRun: RunFailed, wantSteps: map[string]string{"read": StepFailed}, wantError: "instrument hung"},
		{name: "data lost becomes failed", runStatus: RunRunning, steps: []stepRow{read},
			result:  result(messages.StatusDataLost, "read"),
			wantRun: RunFailed, wantSteps: map[string]string{"read": StepFailed}},
		{name: "unknown status dropped", runStatus: RunRunning, steps: []stepRow{read},
			result:  result("exploded", "read"),
			wantRun: RunRunning, wantSteps: map[string]string{"read": StepRunning}},
		{name: "unreadable result dropped", runStatus: RunRunning, steps: []stepRow{read},
			raw:     []byte("nope"),
			wantRun: RunRunning, wantSteps: map[string]string{"read": StepRunning}},
		{name: "duplicate result still advances", runStatus: RunRunning, steps: []stepRow{readDone, after},
			result:  result(messages.StatusCompleted, "read"),
			wantRun: RunRunning, wantSteps: map[string]string{"read": StepCompleted, "after": StepRunning},
			wantSubjects: []string{"lab.command.liquid-handler-1"}},
		{name: "prepare completes, pipette dispatched", runStatus: RunRunning, steps: []stepRow{prepare, pipette},
			result:  result(messages.StatusCompleted, "prepare"),
			wantRun: RunRunning, wantSteps: map[string]string{"prepare": StepCompleted, "pipette": StepRunning},
			wantSubjects: []string{"lab.command.liquid-handler-1"}},
		{name: "failed step blocks dependents, run fails", runStatus: RunRunning, steps: []stepRow{prepare, pipette},
			result:  result(messages.StatusFailed, "prepare"),
			wantRun: RunFailed, wantSteps: map[string]string{"prepare": StepFailed, "pipette": StepPending}},
		{name: "repo write fails, result not acked", runStatus: RunRunning, steps: []stepRow{read},
			result: result(messages.StatusCompleted, "read"), resultErr: dbDown,
			wantErr: dbDown, wantRun: RunRunning, wantSteps: map[string]string{"read": StepRunning}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			repo := &fakeRepo{
				run:       runRow{ID: "run-1", Status: tc.runStatus},
				steps:     tc.steps,
				resultErr: tc.resultErr,
			}
			pub := commonMocks.NewPublisher()
			pub.On("Publish", mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
			ex := &Executor{repo: repo, pub: pub}

			data := tc.raw
			if data == nil {
				var err error
				data, err = json.Marshal(tc.result)
				require.NoError(t, err)
			}
			err := ex.handleResult(context.Background(), data)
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
			ref, msg := stepField(repo, "read")
			require.Equal(t, tc.wantDataRef, ref)
			require.Equal(t, tc.wantError, msg)
			var subjects []string
			for _, m := range pub.Published {
				subjects = append(subjects, m.Subject)
			}
			require.Equal(t, tc.wantSubjects, subjects)
		})
	}
}
