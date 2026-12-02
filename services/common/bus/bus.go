// Package bus holds the NATS helpers both services share.
package bus

import (
	"context"
	"fmt"
	"os"
	"time"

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

// Message is one delivery from a stream, with the ack decision.
type Message interface {
	Data() []byte
	Ack() error
	Nak(delay time.Duration) error
	Term() error
}

// Consumer is a durable consumer on a stream.
type Consumer struct {
	cons jetstream.Consumer
}

// defaultAckWait is how long JetStream waits for an ack before it redelivers.
const defaultAckWait = 5 * time.Minute

// ackWaitEnv names the variable that overrides defaultAckWait, for tests that
// need a redelivery inside a single run. It is a Go duration such as 10s.
const ackWaitEnv = "ACK_WAIT"

// ackWait is the configured ack wait, or the default when ACK_WAIT is unset.
// ValidateAckWait reports a value that is set but unusable.
func ackWait() time.Duration {
	d, err := parseAckWait(os.Getenv(ackWaitEnv))
	if err != nil {
		return defaultAckWait
	}
	return d
}

func parseAckWait(raw string) (time.Duration, error) {
	if raw == "" {
		return defaultAckWait, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("%s must be a duration such as 10s, got %q", ackWaitEnv, raw)
	}
	if d <= 0 {
		return 0, fmt.Errorf("%s must be positive, got %q", ackWaitEnv, raw)
	}
	return d, nil
}

// ValidateAckWait returns an error if ACK_WAIT is set to something unusable. Each
// service calls it at startup, so a bad value stops the process instead of being
// ignored.
func ValidateAckWait() error {
	_, err := parseAckWait(os.Getenv(ackWaitEnv))
	return err
}

// DurableConfig is the consumer both services use: explicit acks, an ack wait of
// 5 minutes unless ACK_WAIT overrides it, and redelivery without limit. An empty
// filter takes every subject in the stream.
func DurableConfig(name, filter string) jetstream.ConsumerConfig {
	return jetstream.ConsumerConfig{
		Durable:       name,
		FilterSubject: filter,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       ackWait(),
		MaxDeliver:    -1,
	}
}

// NewConsumer creates or updates the durable consumer described by cfg on stream.
func NewConsumer(ctx context.Context, js jetstream.JetStream, stream string, cfg jetstream.ConsumerConfig) (Consumer, error) {
	cons, err := js.CreateOrUpdateConsumer(ctx, stream, cfg)
	if err != nil {
		return Consumer{}, err
	}
	return Consumer{cons: cons}, nil
}

// Consume calls handle for each message until the returned stop function is called.
func (c Consumer) Consume(handle func(Message)) (func(), error) {
	cc, err := c.cons.Consume(func(m jetstream.Msg) {
		handle(jsMessage{msg: m})
	})
	if err != nil {
		return nil, err
	}
	return func() { cc.Stop() }, nil
}

type jsMessage struct {
	msg jetstream.Msg
}

func (m jsMessage) Data() []byte                  { return m.msg.Data() }
func (m jsMessage) Ack() error                    { return m.msg.Ack() }
func (m jsMessage) Nak(delay time.Duration) error { return m.msg.NakWithDelay(delay) }
func (m jsMessage) Term() error                   { return m.msg.Term() }
