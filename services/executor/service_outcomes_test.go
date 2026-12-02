package main

import (
	"context"
	"errors"
	"testing"

	commonMocks "github.com/automata-tech/distributed-systems-interview/services/common/mocks"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestStartRunOutcomes(t *testing.T) {
	dbDown := errors.New("db down")
	natsDown := errors.New("nats down")

	read := StepView{Name: "read", DeviceID: "plate-reader-1", DependsOn: []string{}, Status: StepPending}
	shake := StepView{Name: "shake", DeviceID: "liquid-handler-1", DependsOn: []string{}, Status: StepPending}
	read2 := StepView{Name: "read2", DeviceID: "plate-reader-1", DependsOn: []string{}, Status: StepPending}
	after := StepView{Name: "after", DeviceID: "incubator-1", DependsOn: []string{"read"}, Status: StepPending}
	readRunning := StepView{Name: "read", DeviceID: "plate-reader-1", DependsOn: []string{}, Status: StepRunning}

	cases := []struct {
		name         string
		runID        string // default "run-1"
		runStatus    string
		steps        []StepView
		runErr       error
		stepErr      error
		revertErr    error
		publishErr   error
		wantErr      error
		wantRun      string
		wantSteps    map[string]string
		wantSubjects []string
	}{
		{name: "run already running, ready step dispatched", runStatus: RunRunning, steps: []StepView{read},
			wantRun: RunRunning, wantSteps: map[string]string{"read": StepRunning},
			wantSubjects: []string{"lab.command.plate-reader-1"}},
		{name: "run completed, nothing dispatched", runStatus: RunCompleted, steps: []StepView{read},
			wantRun: RunCompleted, wantSteps: map[string]string{"read": StepPending}},
		{name: "run not found", runID: "run-x", runStatus: RunPending, steps: []StepView{read},
			wantErr: ErrRunNotFound, wantRun: RunPending, wantSteps: map[string]string{"read": StepPending}},
		{name: "one ready step", runStatus: RunPending, steps: []StepView{read},
			wantRun: RunRunning, wantSteps: map[string]string{"read": StepRunning},
			wantSubjects: []string{"lab.command.plate-reader-1"}},
		{name: "two devices start together", runStatus: RunPending, steps: []StepView{read, shake},
			wantRun: RunRunning, wantSteps: map[string]string{"read": StepRunning, "shake": StepRunning},
			wantSubjects: []string{"lab.command.plate-reader-1", "lab.command.liquid-handler-1"}},
		{name: "same device runs one at a time", runStatus: RunPending, steps: []StepView{read, read2},
			wantRun: RunRunning, wantSteps: map[string]string{"read": StepRunning, "read2": StepPending},
			wantSubjects: []string{"lab.command.plate-reader-1"}},
		{name: "dependency not complete", runStatus: RunPending, steps: []StepView{read, after},
			wantRun: RunRunning, wantSteps: map[string]string{"read": StepRunning, "after": StepPending},
			wantSubjects: []string{"lab.command.plate-reader-1"}},
		{name: "run already running, step left alone", runStatus: RunRunning, steps: []StepView{readRunning},
			wantRun: RunRunning, wantSteps: map[string]string{"read": StepRunning}},
		{name: "run status update fails", runStatus: RunPending, steps: []StepView{read},
			runErr: dbDown, wantErr: dbDown, wantRun: RunPending, wantSteps: map[string]string{"read": StepPending}},
		{name: "mark running fails", runStatus: RunPending, steps: []StepView{read},
			stepErr: dbDown, wantErr: dbDown, wantRun: RunRunning, wantSteps: map[string]string{"read": StepPending}},
		{name: "publish fails, step reverted", runStatus: RunPending, steps: []StepView{read},
			publishErr: natsDown, wantErr: natsDown, wantRun: RunRunning, wantSteps: map[string]string{"read": StepPending}},
		{name: "publish and revert fail, step stuck", runStatus: RunPending, steps: []StepView{read},
			publishErr: natsDown, revertErr: dbDown, wantErr: dbDown,
			wantRun: RunRunning, wantSteps: map[string]string{"read": StepRunning}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runID := tc.runID
			if runID == "" {
				runID = "run-1"
			}
			repo := &fakeRepo{
				run: RunView{ID: "run-1", Status: tc.runStatus}, steps: tc.steps,
				runErr: tc.runErr, stepErr: tc.stepErr, revertErr: tc.revertErr,
			}
			pub := commonMocks.NewJetStream()
			pub.On("Publish", mock.Anything, mock.Anything, mock.Anything).Return(tc.publishErr).Maybe()
			ex := &Executor{repo: repo, pub: pub}

			_, err := ex.StartRun(context.Background(), runID)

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
