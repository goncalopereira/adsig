package main

import (
	"context"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

type Delivery interface {
	Data() []byte
	Ack() error
	Nak(delay time.Duration) error
	Term() error
}

type consumer interface {
	Consume(handler func(Delivery)) (func(), error)
}

type jsConsumer struct {
	cons jetstream.Consumer
}

func (c jsConsumer) Consume(handler func(Delivery)) (func(), error) {
	cc, err := c.cons.Consume(func(m jetstream.Msg) {
		handler(jsDelivery{msg: m})
	})
	if err != nil {
		return nil, err
	}
	return func() { cc.Stop() }, nil
}

type jsDelivery struct {
	msg jetstream.Msg
}

func (d jsDelivery) Data() []byte                  { return d.msg.Data() }
func (d jsDelivery) Ack() error                    { return d.msg.Ack() }
func (d jsDelivery) Nak(delay time.Duration) error { return d.msg.NakWithDelay(delay) }
func (d jsDelivery) Term() error                   { return d.msg.Term() }

type jsPublisher struct {
	js jetstream.JetStream
}

func (p jsPublisher) Publish(ctx context.Context, subject string, data []byte) (*jetstream.PubAck, error) {
	return p.js.Publish(ctx, subject, data)
}
