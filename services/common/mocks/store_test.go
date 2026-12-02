package mocks

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestStore(t *testing.T) {
	const key = "runs/run-1/steps/read/job"
	data := []byte("data")

	cases := []struct {
		name       string
		objects    map[string][]byte
		key        string
		wantExists bool
		wantData   []byte
		wantErr    bool
	}{
		{name: "stored object", objects: map[string][]byte{key: data}, key: key, wantExists: true, wantData: data},
		{name: "missing object", key: "missing", wantExists: false, wantErr: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			s := NewStore("lab-data")
			for k, v := range tc.objects {
				s.Objects[k] = v
			}

			require.Equal(t, "s3://lab-data/"+tc.key, s.Ref(tc.key))

			ok, err := s.Exists(ctx, tc.key)
			require.NoError(t, err)
			require.Equal(t, tc.wantExists, ok)

			got, err := s.Get(ctx, tc.key)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.wantData, got)
		})
	}
}

func TestStorePutThenRead(t *testing.T) {
	ctx := context.Background()
	s := NewStore("lab-data")
	s.On("Put", mock.Anything, "runs/run-1/steps/read/job", mock.Anything).Return("", nil).Once()

	ref, err := s.Put(ctx, "runs/run-1/steps/read/job", []byte("data"))
	require.NoError(t, err)
	require.Equal(t, "s3://lab-data/runs/run-1/steps/read/job", ref)
}
