package config

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRequire(t *testing.T) {
	cases := []struct {
		name    string
		env     map[string]string
		names   []string
		want    map[string]string
		wantErr string
	}{
		{name: "all set", env: map[string]string{"A": "1", "B": "2"}, names: []string{"A", "B"},
			want: map[string]string{"A": "1", "B": "2"}},
		{name: "one missing", env: map[string]string{"A": "1"}, names: []string{"A", "B"},
			wantErr: "environment variables required: B"},
		{name: "several missing reported together", env: map[string]string{}, names: []string{"A", "B"},
			wantErr: "environment variables required: A, B"},
		{name: "empty counts as missing", env: map[string]string{"A": ""}, names: []string{"A"},
			wantErr: "environment variables required: A"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for k, v := range tc.env {
				t.Setenv(k, v)
			}

			got, err := Require(tc.names...)

			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}
