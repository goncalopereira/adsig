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
	run         runRow
	steps       []stepRow
	runErr      error // SetRunStatus fails
	stepErr     error // SetStepStatus to running fails
	revertErr   error // SetStepStatus to pending fails
	resultErr   error // SetStepResult fails
	cancelErr   error // CancelRun fails
	cancelCalls int   // how many times CancelRun was called
}

// CancelRun mirrors the SQL: a pending or running run and its pending or running
// steps become cancelled; a finished run is left alone.
func (f *fakeRepo) CancelRun(ctx context.Context, runID string) (bool, error) {
	f.cancelCalls++
	if f.cancelErr != nil {
		return false, f.cancelErr
	}
	if runID != f.run.ID || (f.run.Status != RunPending && f.run.Status != RunRunning) {
		return false, nil
	}
	f.run.Status = RunCancelled
	for i := range f.steps {
		s := &f.steps[i]
		if s.Status == StepPending || s.Status == StepRunning {
			s.Status = StepCancelled
		}
	}
	return true, nil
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

func (f *fakeRepo) FindRun(ctx context.Context, runID string) (runRow, bool, error) {
	if runID != f.run.ID {
		return runRow{}, false, nil
	}
	return f.run, true, nil
}

func (f *fakeRepo) ListSteps(ctx context.Context, runID string) ([]stepRow, error) {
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
		run: runRow{ID: "run-1", Status: RunPending},
		steps: []stepRow{
			{Name: "read", DeviceID: "plate-reader-1", DependsOn: []string{}, Status: StepPending},
		},
	}
	pub := commonMocks.NewPublisher()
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
