package main

import (
	"context"
	"encoding/json"
	"log"

	"github.com/automata-tech/distributed-systems-interview/services/common/messages"
)

// stepOutcome maps a driver's result status to a step status. ok is false for a
// status this executor does not know.
func stepOutcome(driverStatus string) (status string, ok bool) {
	switch driverStatus {
	case messages.StatusCompleted:
		return StepCompleted, true
	case messages.StatusFailed, messages.StatusHung, messages.StatusDataLost:
		return StepFailed, true
	}
	return "", false
}

// handleResult applies one driver result. Unreadable results and unknown statuses
// are dropped, since redelivering them would never help.
func (e *Executor) handleResult(ctx context.Context, data []byte) error {
	var res messages.JobResult
	if err := json.Unmarshal(data, &res); err != nil {
		log.Printf("executor: dropping unreadable result: %v", err)
		return nil
	}
	status, ok := stepOutcome(res.Status)
	if !ok {
		log.Printf("executor: dropping result with unknown status %q", res.Status)
		return nil
	}
	// A result for a step that is no longer running changes nothing, but the run
	// still advances, so a retry after a failed dispatch can finish the work.
	if _, err := e.repo.SetStepResult(ctx, res.RunID, res.StepName, status, res.Error, res.DataRef); err != nil {
		return err
	}
	return e.advance(ctx, res.RunID)
}

// advance dispatches what is ready, and finishes the run when nothing is left.
func (e *Executor) advance(ctx context.Context, runID string) error {
	rv, err := e.GetRun(ctx, runID)
	if err != nil {
		return err
	}
	if rv.Status != RunRunning {
		return nil
	}
	if err := e.dispatchReady(ctx, rv); err != nil {
		return err
	}
	if rv, err = e.GetRun(ctx, runID); err != nil {
		return err
	}
	if canProgress(rv) {
		return nil
	}
	final := RunCompleted
	if anyFailed(rv) {
		final = RunFailed
	}
	_, err = e.repo.SetRunStatus(ctx, runID, RunRunning, final)
	return err
}

// canProgress reports whether the run can still move: a step is running,
// or the scheduler has something it could start.
func canProgress(rv RunView) bool {
	for _, s := range rv.Steps {
		if s.Status == StepRunning {
			return true
		}
	}
	return len(NextSteps(stepStates(rv))) > 0
}

func anyFailed(rv RunView) bool {
	for _, s := range rv.Steps {
		if s.Status == StepFailed {
			return true
		}
	}
	return false
}
