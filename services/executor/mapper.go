package main

import (
	"strconv"
	"time"

	"github.com/automata-tech/distributed-systems-interview/services/common/messages"
)

// toRunView maps stored rows to the API shape. Steps is an empty slice, not nil,
// for a run with no steps, so the API reports [].
func toRunView(run runRow, steps []stepRow) RunView {
	rv := RunView{
		ID:           run.ID,
		WorkflowName: run.WorkflowName,
		Status:       run.Status,
		CreatedAt:    run.CreatedAt,
		UpdatedAt:    run.UpdatedAt,
		StartedAt:    run.StartedAt,
		FinishedAt:   run.FinishedAt,
		Steps:        []StepView{},
	}
	for _, st := range steps {
		//nolint:staticcheck // S1016: keep the explicit mapping so repo rows and API views stay independent
		rv.Steps = append(rv.Steps, StepView{
			Name:       st.Name,
			DeviceID:   st.DeviceID,
			DependsOn:  st.DependsOn,
			Status:     st.Status,
			StartedAt:  st.StartedAt,
			FinishedAt: st.FinishedAt,
			Error:      st.Error,
			DataRef:    st.DataRef,
			RetryAt:    st.RetryAt,
		})
	}
	return rv
}

// stepStates converts a run's API steps to the scheduler's input.
func stepStates(rv RunView) []StepState {
	states := make([]StepState, len(rv.Steps))
	for i, s := range rv.Steps {
		states[i] = StepState{Name: s.Name, DeviceID: s.DeviceID, DependsOn: s.DependsOn, Status: s.Status}
	}
	return states
}

// toJobCommand maps an outbox row to the command the driver receives. JobID
// names the attempt, so a retry is a new job, while a redispatch of the same
// attempt is the same job.
func toJobCommand(row outboxRow) messages.JobCommand {
	return messages.JobCommand{
		JobID:    row.RunID + "-" + row.StepName + "-" + strconv.Itoa(row.Attempt),
		RunID:    row.RunID,
		StepName: row.StepName,
		Device:   row.DeviceID,
		Attempt:  row.Attempt,
	}
}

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

// retryable reports whether a failed attempt may run again. The instrument
// decides: its flag on the result is the only input. Data lost is never retried,
// since the data it would produce is already gone.
func retryable(res messages.JobResult) bool {
	failed := res.Status == messages.StatusFailed || res.Status == messages.StatusHung
	return failed && res.Retryable
}

// isWaiting reports whether a step is holding for its retry wait at now.
func isWaiting(s StepView, now time.Time) bool {
	return s.Status == StepPending && s.RetryAt != nil && s.RetryAt.After(now)
}

// withoutWaiting returns the run with its waiting steps removed, so the
// scheduler neither starts them early nor counts them as finished.
func withoutWaiting(rv RunView, now time.Time) RunView {
	kept := []StepView{}
	for _, st := range rv.Steps {
		if !isWaiting(st, now) {
			kept = append(kept, st)
		}
	}
	rv.Steps = kept
	return rv
}

// anyWaiting reports whether any step is holding for its retry wait.
func anyWaiting(rv RunView, now time.Time) bool {
	for _, st := range rv.Steps {
		if isWaiting(st, now) {
			return true
		}
	}
	return false
}
