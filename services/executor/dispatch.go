package main

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	commandStreamName = "LAB_COMMANDS"
	resultStreamName  = "LAB_RESULTS"
	commandSubject    = "lab.command."
)

// JobCommand is what the executor sends a driver. The driver's copy lives in
// services/driver/messages.go; the two must agree on the JSON.
type JobCommand struct {
	JobID    string `json:"job_id"`
	RunID    string `json:"run_id"`
	StepName string `json:"step_name"`
	Device   string `json:"device"`
}

// commandPublisher sends a command to a subject.
type commandPublisher interface {
	Publish(ctx context.Context, subject string, data []byte) error
}

type jsCommandPublisher struct {
	js jetstream.JetStream
}

func (p jsCommandPublisher) Publish(ctx context.Context, subject string, data []byte) error {
	_, err := p.js.Publish(ctx, subject, data)
	return err
}

// stepStates converts a run's steps to the scheduler's input.
func stepStates(rv RunView) []StepState {
	states := make([]StepState, len(rv.Steps))
	for i, s := range rv.Steps {
		states[i] = StepState{Name: s.Name, DeviceID: s.DeviceID, DependsOn: s.DependsOn, Status: s.Status}
	}
	return states
}

// dispatchReady sends a command for every step the scheduler says can start now.
func (e *Executor) dispatchReady(ctx context.Context, runID string) error {
	rv, err := e.GetRun(ctx, runID)
	if err != nil {
		return err
	}
	for _, name := range NextSteps(stepStates(rv)) {
		if err := e.dispatch(ctx, runID, name, deviceOf(rv, name)); err != nil {
			return err
		}
	}
	return nil
}

// dispatch marks the step running, then publishes its command. The conditional
// update in MarkStepRunning means a step is dispatched at most once.
func (e *Executor) dispatch(ctx context.Context, runID, stepName, device string) error {
	marked, err := e.repo.SetStepStatus(ctx, runID, stepName, StepPending, StepRunning)
	if err != nil {
		return fmt.Errorf("mark %s running: %w", stepName, err)
	}
	if !marked {
		return nil
	}
	data, err := json.Marshal(JobCommand{
		JobID:    runID + "-" + stepName, // stable, so a redispatch is the same job
		RunID:    runID,
		StepName: stepName,
		Device:   device,
	})
	if err != nil {
		return err
	}
	if err := e.pub.Publish(ctx, commandSubject+device, data); err != nil {
		// Put the step back so the next dispatch can try again.
		if _, revertErr := e.repo.SetStepStatus(ctx, runID, stepName, StepRunning, StepPending); revertErr != nil {
			return fmt.Errorf("publish %s: %v; revert: %w", stepName, err, revertErr)
		}
		return fmt.Errorf("publish %s: %w", stepName, err)
	}
	return nil
}

func deviceOf(rv RunView, stepName string) string {
	for _, s := range rv.Steps {
		if s.Name == stepName {
			return s.DeviceID
		}
	}
	return ""
}
