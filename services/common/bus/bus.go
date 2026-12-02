// Package bus holds the NATS helpers both services share.
package bus

import (
	"context"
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

// DurableConfig is the consumer both services use: explicit acks, a 5 minute ack
// wait, and redelivery without limit. An empty filter takes every subject in the stream.
func DurableConfig(name, filter string) jetstream.ConsumerConfig {
	return jetstream.ConsumerConfig{
		Durable:       name,
		FilterSubject: filter,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       5 * time.Minute,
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
