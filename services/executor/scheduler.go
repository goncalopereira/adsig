package main

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/automata-tech/distributed-systems-interview/services/common/messages"
)

// Decides what should start next. Given, and working.
//
// A pure function: it does no I/O and keeps no state. You call it with the
// steps of one run as they are now, and it tells you which to start. When and
// how often you call it, and what you do with the answer, is up to you.

type StepState struct {
	Name      string
	DeviceID  string
	DependsOn []string
	Status    string
}

// NextSteps returns the names of the steps that should start now, in workflow
// order.
//
// A step should start when it is pending, everything it depends on has
// completed, and its device is not already running a step of this run. A
// device does one thing at a time, so at most one step per device is
// returned.
func NextSteps(steps []StepState) []string {
	completed := map[string]bool{}
	occupied := map[string]bool{}
	for _, s := range steps {
		if s.Status == StepCompleted {
			completed[s.Name] = true
		}
		if s.Status == StepRunning {
			occupied[s.DeviceID] = true
		}
	}

	var chosen []string
	for _, s := range steps {
		if s.Status != StepPending || occupied[s.DeviceID] {
			continue
		}
		ready := true
		for _, dep := range s.DependsOn {
			if !completed[dep] {
				ready = false
				break
			}
		}
		if ready {
			chosen = append(chosen, s.Name)
			occupied[s.DeviceID] = true
		}
	}
	return chosen
}

// Decision is what the executor should do next for a run.
type Decision struct {
	// Start is the steps to dispatch now, in workflow order.
	Start []string
	// RunStatus is RunCompleted or RunFailed when nothing is running and nothing
	// can start. It is empty while the run can still move.
	RunStatus string
}

// Decide says what to start next, and whether the run is finished.
//
// A run finishes when no step is running and none can start. It is failed if any
// step failed, and completed otherwise. A failed step leaves its dependents pending.
func Decide(steps []StepState) Decision {
	start := NextSteps(steps)
	if len(start) > 0 || anyRunning(steps) {
		return Decision{Start: start}
	}
	if anyFailed(steps) {
		return Decision{RunStatus: RunFailed}
	}
	return Decision{RunStatus: RunCompleted}
}

func anyRunning(steps []StepState) bool {
	for _, s := range steps {
		if s.Status == StepRunning {
			return true
		}
	}
	return false
}

func anyFailed(steps []StepState) bool {
	for _, s := range steps {
		if s.Status == StepFailed {
			return true
		}
	}
	return false
}

// stepStates converts a run's steps to the scheduler's input.
func stepStates(rv RunView) []StepState {
	states := make([]StepState, len(rv.Steps))
	for i, s := range rv.Steps {
		states[i] = StepState{Name: s.Name, DeviceID: s.DeviceID, DependsOn: s.DependsOn, Status: s.Status}
	}
	return states
}

// advance asks Decide what to do next for a running run, and carries it out.
// A failure stops it partway; calling advance again finishes the work, since
// dispatch only starts steps that are still pending.
func (e *Executor) advance(ctx context.Context, runID string) error {
	rv, err := e.GetRun(ctx, runID)
	if err != nil {
		return err
	}
	if rv.Status != RunRunning {
		return nil
	}
	d := Decide(stepStates(rv))
	devices := map[string]string{}
	for _, s := range rv.Steps {
		devices[s.Name] = s.DeviceID
	}
	for _, name := range d.Start {
		if err := e.dispatch(ctx, runID, name, devices[name]); err != nil {
			return err
		}
	}
	if d.RunStatus == "" {
		return nil
	}
	_, err = e.repo.SetRunStatus(ctx, runID, RunRunning, d.RunStatus)
	return err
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
