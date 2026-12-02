package messages

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMessages(t *testing.T) {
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
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, tc.got)
		})
	}
}
