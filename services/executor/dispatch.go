package main

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/automata-tech/distributed-systems-interview/services/common/messages"
)

// stepStates converts a run's steps to the scheduler's input.
func stepStates(rv RunView) []StepState {
	states := make([]StepState, len(rv.Steps))
	for i, s := range rv.Steps {
		states[i] = StepState{Name: s.Name, DeviceID: s.DeviceID, DependsOn: s.DependsOn, Status: s.Status}
	}
	return states
}

// dispatchReady sends a command for every step the scheduler says can start now.
// A failure stops the loop; a later StartRun on the same run dispatches the rest.
func (e *Executor) dispatchReady(ctx context.Context, rv RunView) error {
	devices := map[string]string{}
	for _, s := range rv.Steps {
		devices[s.Name] = s.DeviceID
	}
	for _, name := range NextSteps(stepStates(rv)) {
		if err := e.dispatch(ctx, rv.ID, name, devices[name]); err != nil {
			return err
		}
	}
	return nil
}

// dispatch marks the step running, then publishes its command. The conditional
// update in SetStepStatus means a step is dispatched at most once.
func (e *Executor) dispatch(ctx context.Context, runID, stepName, device string) error {
	marked, err := e.repo.SetStepStatus(ctx, runID, stepName, StepPending, StepRunning)
	if err != nil {
		return fmt.Errorf("mark %s running: %w", stepName, err)
	}
	if !marked {
		return nil
	}
	data, err := json.Marshal(messages.JobCommand{
		JobID:    runID + "-" + stepName, // stable, so a redispatch is the same job
		RunID:    runID,
		StepName: stepName,
		Device:   device,
	})
	if err != nil {
		return err
	}
	if err := e.pub.Publish(ctx, messages.CommandSubject(device), data); err != nil {
		// Put the step back so the next dispatch can try again.
		if _, revertErr := e.repo.SetStepStatus(ctx, runID, stepName, StepRunning, StepPending); revertErr != nil {
			return fmt.Errorf("publish %s: %v; revert: %w", stepName, err, revertErr)
		}
		return fmt.Errorf("publish %s: %w", stepName, err)
	}
	return nil
}
