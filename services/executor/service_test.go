package main

import (
	"context"
	"errors"
	"os"
	"testing"

	commonMocks "github.com/automata-tech/distributed-systems-interview/services/common/mocks"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// fakeRepo keeps one run in memory. It only stores and returns rows; the
// conditional updates mirror the SQL, which decides nothing itself.
type fakeRepo struct {
	run       runRecord
	steps     []stepRecord
	runErr    error // SetRunStatus fails
	stepErr   error // SetStepStatus to running fails
	revertErr error // SetStepStatus to pending fails
	resultErr error // SetStepResult fails
}

func (f *fakeRepo) SetStepResult(ctx context.Context, runID, stepName, to, errMsg, dataRef string) (bool, error) {
	if f.resultErr != nil {
		return false, f.resultErr
	}
	for i := range f.steps {
		s := &f.steps[i]
		if s.Name == stepName && s.Status == StepRunning {
			s.Status = to
			if errMsg != "" {
				s.Error = &errMsg
			}
			if dataRef != "" {
				s.DataRef = &dataRef
			}
			return true, nil
		}
	}
	return false, nil
}

func (f *fakeRepo) InsertRun(ctx context.Context, runID, workflowName string, steps []StepTemplate) error {
	return errors.New("not used in this test")
}

func (f *fakeRepo) FindRun(ctx context.Context, runID string) (runRecord, bool, error) {
	if runID != f.run.ID {
		return runRecord{}, false, nil
	}
	return f.run, true, nil
}

func (f *fakeRepo) ListSteps(ctx context.Context, runID string) ([]stepRecord, error) {
	return f.steps, nil
}

func (f *fakeRepo) ListRunIDs(ctx context.Context) ([]string, error) {
	return []string{f.run.ID}, nil
}

func (f *fakeRepo) SetRunStatus(ctx context.Context, runID, from, to string) (bool, error) {
	if f.runErr != nil {
		return false, f.runErr
	}
	if runID != f.run.ID || f.run.Status != from {
		return false, nil
	}
	f.run.Status = to
	return true, nil
}

func (f *fakeRepo) SetStepStatus(ctx context.Context, runID, stepName, from, to string) (bool, error) {
	if to == StepRunning && f.stepErr != nil {
		return false, f.stepErr
	}
	if to == StepPending && f.revertErr != nil {
		return false, f.revertErr
	}
	for i := range f.steps {
		s := &f.steps[i]
		if s.Name == stepName && s.Status == from {
			s.Status = to
			return true, nil
		}
	}
	return false, nil
}

func TestStartRunDispatchesSingleCommand(t *testing.T) {
	repo := &fakeRepo{
		run: runRecord{ID: "run-1", Status: RunPending},
		steps: []stepRecord{
			{Name: "read", DeviceID: "plate-reader-1", DependsOn: []string{}, Status: StepPending},
		},
	}
	pub := commonMocks.NewJetStream()
	pub.On("Publish", mock.Anything, "lab.command.plate-reader-1", mock.Anything).Return(nil).Once()
	ex := &Executor{repo: repo, pub: pub}

	rv, err := ex.StartRun(context.Background(), "run-1")

	require.NoError(t, err)
	require.Equal(t, RunRunning, rv.Status)
	require.Equal(t, StepRunning, rv.Steps[0].Status)
	require.Len(t, pub.Published, 1)
	fixture, err := os.ReadFile("../common/testdata/command_read.json")
	require.NoError(t, err)
	require.JSONEq(t, string(fixture), string(pub.Published[0].Data))
}
