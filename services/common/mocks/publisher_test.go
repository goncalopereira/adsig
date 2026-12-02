package mocks

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestPublisherHappyPath(t *testing.T) {
	p := NewPublisher()
	p.On("Publish", mock.Anything, "lab.result.plate-reader-1", mock.Anything).Return(nil).Once()

	require.NoError(t, p.Publish(context.Background(), "lab.result.plate-reader-1", []byte(`{"status":"completed"}`)))
	require.Len(t, p.Published, 1)
	p.AssertExpectations(t)
}
