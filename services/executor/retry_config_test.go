package main

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRetryWait(t *testing.T) {
	cases := []struct {
		name    string
		raw     string
		want    time.Duration
		wantErr bool
	}{
		{"unset uses the default hang duration", "", 30 * time.Second, false},
		{"a configured hang duration", "60s", time.Minute, false},
		{"not a duration", "soon", 0, true},
		{"zero is not a wait", "0s", 0, true},
		{"negative is not a wait", "-5s", 0, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := retryWait(tc.raw)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}
