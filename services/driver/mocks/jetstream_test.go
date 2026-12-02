package mocks

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestJetStreamHappyPath(t *testing.T) {
	js := NewJetStream("LAB_RESULTS")
	js.On("Publish", mock.Anything, "lab.result.plate-reader-1", mock.Anything).Return(nil).Once()

	ack, err := js.Publish(context.Background(), "lab.result.plate-reader-1", []byte(`{"status":"completed"}`))
	require.NoError(t, err)
	require.Equal(t, "LAB_RESULTS", ack.Stream)
	require.Equal(t, uint64(1), ack.Sequence)
	require.Len(t, js.Published, 1)
	js.AssertExpectations(t)

	d := NewDelivery("lab.command.plate-reader-1", []byte(`{"job_id":"job-1"}`))
	require.Equal(t, uint64(1), d.NumDelivered)
	require.NoError(t, d.Ack())
	require.Equal(t, "acked", d.Disposition())
	require.Error(t, d.Ack())
}
