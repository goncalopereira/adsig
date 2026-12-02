package messages

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMessages(t *testing.T) {
	cmd := JobCommand{JobID: "run-1-read", RunID: "run-1", StepName: "read", Device: "plate-reader-1"}

	cases := []struct {
		name string
		got  string
		want string
	}{
		{"command subject", CommandSubject("plate-reader-1"), "lab.command.plate-reader-1"},
		{"result subject", ResultSubject("plate-reader-1"), "lab.result.plate-reader-1"},
		{"command stream", CommandStream, "LAB_COMMANDS"},
		{"result stream", ResultStream, "LAB_RESULTS"},
		{"command filter", CommandFilter, "lab.command.>"},
		{"result filter", ResultFilter, "lab.result.>"},
		{"data key", DataKey(cmd), "runs/run-1/steps/read/run-1-read"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, tc.got)
		})
	}
}
