// Package bus holds the NATS helpers both services share.
package bus

import (
	"context"

	"github.com/nats-io/nats.go/jetstream"
)

// Publisher sends a message to a subject.
type Publisher interface {
	Publish(ctx context.Context, subject string, data []byte) error
}

// JetStreamPublisher publishes through JetStream, so the message is stored in
// the stream that captures its subject.
type JetStreamPublisher struct {
	JS jetstream.JetStream
}

func (p JetStreamPublisher) Publish(ctx context.Context, subject string, data []byte) error {
	_, err := p.JS.Publish(ctx, subject, data)
	return err
}
