package main

import (
	"encoding/json"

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

// StartedStep is one step to start, with the command to send for it.
type StartedStep struct {
	Name    string
	Subject string
	Payload []byte
}

// Decision is what the executor should do next for a run.
type Decision struct {
	// Starts is the steps to start now, in workflow order.
	Starts []StartedStep
	// RunStatus is RunCompleted or RunFailed when nothing is running and nothing
	// can start. It is empty while the run can still move.
	RunStatus string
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

// Decide says what to start next, and whether the run is finished.
//
// A run finishes when no step is running and none can start. It is failed if any
// step failed, and completed otherwise. A failed step leaves its dependents pending.
// Each start carries the command to send for it, so the caller only has to write it.
func Decide(runID string, steps []StepState) (Decision, error) {
	devices := map[string]string{}
	for _, s := range steps {
		devices[s.Name] = s.DeviceID
	}

	var d Decision
	names := NextSteps(steps)
	for _, name := range names {
		payload, err := json.Marshal(messages.JobCommand{
			JobID:    runID + "-" + name, // stable, so a redispatch is the same job
			RunID:    runID,
			StepName: name,
			Device:   devices[name],
		})
		if err != nil {
			return Decision{}, err
		}
		d.Starts = append(d.Starts, StartedStep{
			Name:    name,
			Subject: messages.CommandSubject(devices[name]),
			Payload: payload,
		})
	}
	if len(names) > 0 || anyRunning(steps) {
		return d, nil
	}
	if anyFailed(steps) {
		d.RunStatus = RunFailed
	} else {
		d.RunStatus = RunCompleted
	}
	return d, nil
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
