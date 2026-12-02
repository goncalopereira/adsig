package main

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/automata-tech/distributed-systems-interview/services/common/messages"
)

func TestToRunViewReportsEmptyStepsAsList(t *testing.T) {
	rv := toRunView(runRow{ID: "run-1", Status: RunPending}, nil)

	require.NotNil(t, rv.Steps)
	require.Empty(t, rv.Steps)
}

func TestToRunViewCopiesStepFields(t *testing.T) {
	errMsg := "boom"
	rv := toRunView(runRow{ID: "run-1", Status: RunRunning}, []stepRow{
		{Name: "read", DeviceID: "plate-reader-1", DependsOn: []string{"prepare"}, Status: StepFailed, Error: &errMsg},
	})

	require.Equal(t, "run-1", rv.ID)
	require.Equal(t, []StepView{{Name: "read", DeviceID: "plate-reader-1", DependsOn: []string{"prepare"}, Status: StepFailed, Error: &errMsg}}, rv.Steps)
}

func TestStepStatesKeepsSchedulingFields(t *testing.T) {
	states := stepStates(RunView{Steps: []StepView{
		{Name: "read", DeviceID: "plate-reader-1", DependsOn: []string{}, Status: StepPending},
	}})

	require.Equal(t, []StepState{{Name: "read", DeviceID: "plate-reader-1", DependsOn: []string{}, Status: StepPending}}, states)
}

func TestToJobCommandIsStableForRedispatch(t *testing.T) {
	cmd := toJobCommand(outboxRow{ID: 7, RunID: "run-1", StepName: "read", DeviceID: "plate-reader-1", Attempt: 2})

	require.Equal(t, messages.JobCommand{JobID: "run-1-read-2", RunID: "run-1", StepName: "read", Device: "plate-reader-1", Attempt: 2}, cmd)
}

func TestStepOutcome(t *testing.T) {
	cases := []struct {
		driver string
		want   string
		ok     bool
	}{
		{messages.StatusCompleted, StepCompleted, true},
		{messages.StatusFailed, StepFailed, true},
		{messages.StatusHung, StepFailed, true},
		{messages.StatusDataLost, StepFailed, true},
		{"exploded", "", false},
	}
	for _, tc := range cases {
		t.Run(tc.driver, func(t *testing.T) {
			got, ok := stepOutcome(tc.driver)

			require.Equal(t, tc.ok, ok)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestRunViewHTTPShapeHasNoUpdatedAt(t *testing.T) {
	rv := toRunView(runRow{ID: "run-1", Status: RunRunning, UpdatedAt: time.Now()}, nil)

	b, err := json.Marshal(rv)
	require.NoError(t, err)
	var fields map[string]any
	require.NoError(t, json.Unmarshal(b, &fields))
	require.NotContains(t, fields, "UpdatedAt")
	require.NotContains(t, fields, "updated_at")
	require.NotContains(t, fields, "updatedAt")
}

func TestRetryable(t *testing.T) {
	cases := []struct {
		name   string
		status string
		flag   bool
		want   bool
	}{
		{"failed and retryable", messages.StatusFailed, true, true},
		{"failed and not retryable", messages.StatusFailed, false, false},
		{"hung and retryable", messages.StatusHung, true, true},
		{"hung and not retryable", messages.StatusHung, false, false},
		{"data lost is never retried", messages.StatusDataLost, true, false},
		{"completed is never retried", messages.StatusCompleted, true, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, retryable(messages.JobResult{Status: tc.status, Retryable: tc.flag}))
		})
	}
}
