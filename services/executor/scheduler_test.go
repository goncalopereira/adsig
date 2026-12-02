package main

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/automata-tech/distributed-systems-interview/services/common/messages"
)

func startNames(d Decision) []string {
	var names []string
	for _, s := range d.Starts {
		names = append(names, s.Name)
	}
	return names
}

func TestDecide(t *testing.T) {
	cases := []struct {
		name      string
		steps     []StepState
		wantStart []string
		wantRun   string
	}{
		{
			name:      "first step is ready",
			steps:     []StepState{{Name: "read", DeviceID: "plate-reader-1", Status: StepPending}},
			wantStart: []string{"read"},
		},
		{
			name:    "nothing ready and nothing running completes the run",
			steps:   []StepState{{Name: "read", DeviceID: "plate-reader-1", Status: StepCompleted}},
			wantRun: RunCompleted,
		},
		{
			name:  "running step keeps the run going",
			steps: []StepState{{Name: "read", DeviceID: "plate-reader-1", Status: StepRunning}},
		},
		{
			name: "failed step blocks dependents and fails the run",
			steps: []StepState{
				{Name: "prepare", DeviceID: "liquid-handler-1", Status: StepFailed},
				{Name: "pipette", DeviceID: "liquid-handler-1", DependsOn: []string{"prepare"}, Status: StepPending},
			},
			wantRun: RunFailed,
		},
		{
			name: "failed step does not stop an independent ready step",
			steps: []StepState{
				{Name: "prepare", DeviceID: "liquid-handler-1", Status: StepFailed},
				{Name: "read", DeviceID: "plate-reader-1", Status: StepPending},
			},
			wantStart: []string{"read"},
		},
		{
			name: "dependent starts once its dependency completes",
			steps: []StepState{
				{Name: "prepare", DeviceID: "liquid-handler-1", Status: StepCompleted},
				{Name: "pipette", DeviceID: "liquid-handler-1", DependsOn: []string{"prepare"}, Status: StepPending},
			},
			wantStart: []string{"pipette"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d, err := Decide("run-1", tc.steps)

			require.NoError(t, err)
			require.Equal(t, tc.wantStart, startNames(d))
			require.Equal(t, tc.wantRun, d.RunStatus)
		})
	}
}

func TestDecideCarriesCommand(t *testing.T) {
	steps := []StepState{{Name: "read", DeviceID: "plate-reader-1", Status: StepPending}}

	d, err := Decide("run-1", steps)

	require.NoError(t, err)
	require.Len(t, d.Starts, 1)
	require.Equal(t, "lab.command.plate-reader-1", d.Starts[0].Subject)
	var cmd messages.JobCommand
	require.NoError(t, json.Unmarshal(d.Starts[0].Payload, &cmd))
	require.Equal(t, messages.JobCommand{JobID: "run-1-read", RunID: "run-1", StepName: "read", Device: "plate-reader-1"}, cmd)
}
