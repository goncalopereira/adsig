package mocks

import (
	"context"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// jsMsg presents a Delivery as the jetstream.Msg the bus consumes.
type jsMsg struct {
	jetstream.Msg
	d *Delivery
}

func (m jsMsg) Data() []byte                       { return m.d.Data() }
func (m jsMsg) Ack() error                         { return m.d.Ack() }
func (m jsMsg) NakWithDelay(d time.Duration) error { return m.d.Nak(d) }
func (m jsMsg) Term() error                        { return m.d.Term() }

// FakeConsumeContext records whether the consumer was stopped.
type FakeConsumeContext struct {
	jetstream.ConsumeContext
	Stopped bool
}

func (c *FakeConsumeContext) Stop() { c.Stopped = true }

// FakeConsumer hands each of Msgs to the handler it is given.
type FakeConsumer struct {
	jetstream.Consumer
	Msgs []*Delivery
	CC   *FakeConsumeContext
}

func (c *FakeConsumer) Consume(handler jetstream.MessageHandler, _ ...jetstream.PullConsumeOpt) (jetstream.ConsumeContext, error) {
	for _, m := range c.Msgs {
		handler(jsMsg{d: m})
	}
	if c.CC == nil {
		c.CC = &FakeConsumeContext{}
	}
	return c.CC, nil
}

// FakeJetStream records streams, consumers and publishes. Cons is returned from
// CreateOrUpdateConsumer.
type FakeJetStream struct {
	jetstream.JetStream
	Streams    []jetstream.StreamConfig
	StreamErr  error
	ConsStream string
	ConsCfg    jetstream.ConsumerConfig
	Cons       *FakeConsumer
	Published  []string
	PublishErr error
}

func (j *FakeJetStream) CreateOrUpdateStream(_ context.Context, cfg jetstream.StreamConfig) (jetstream.Stream, error) {
	j.Streams = append(j.Streams, cfg)
	return nil, j.StreamErr
}

func (j *FakeJetStream) CreateOrUpdateConsumer(_ context.Context, stream string, cfg jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	j.ConsStream = stream
	j.ConsCfg = cfg
	return j.Cons, nil
}

func (j *FakeJetStream) Publish(_ context.Context, subject string, _ []byte, _ ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	if j.PublishErr != nil {
		return nil, j.PublishErr
	}
	j.Published = append(j.Published, subject)
	return &jetstream.PubAck{}, nil
}
