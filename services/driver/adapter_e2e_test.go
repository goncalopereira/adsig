package main

import (
	"os"
	"testing"

	"github.com/automata-tech/distributed-systems-interview/services/driver/instrument"
	driverMocks "github.com/automata-tech/distributed-systems-interview/services/driver/mocks"
	"github.com/stretchr/testify/require"
)

// TestExecutorCommandRunsOnAdapter feeds the command the executor sends into the real adapter.
// The executor's test checks that it sends exactly this fixture.
func TestExecutorCommandRunsOnAdapter(t *testing.T) {
	fixture, err := os.ReadFile("../common/testdata/command_read.json")
	require.NoError(t, err)
	job := instrument.Job{JobID: "run-1-read", RunID: "run-1", StepName: "read"}
	in := newPlateReader(t, job)
	pub, store := newResults(t)
	d := driverMocks.NewDelivery("lab.command.plate-reader-1", fixture)

	runDeliveries(t, in, pub, store, d)

	require.Equal(t, "acked", d.Disposition())
	require.Equal(t, "completed", decodeResult(t, pub.Published).Status)
}
