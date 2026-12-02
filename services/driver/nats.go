package main

import (
	"context"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const busyRetryDelay = 10 * time.Second

type Delivery interface {
	Data() []byte
	Ack() error
	Nak(delay time.Duration) error
	Term() error
}

type consumer interface {
	Consume(handler func(Delivery)) (func(), error)
}

func commandConsumerConfig(device string) jetstream.ConsumerConfig {
	return jetstream.ConsumerConfig{
		Durable:       "driver-" + device,
		FilterSubject: commandSubject(device),
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       5 * time.Minute,
		MaxDeliver:    -1,
	}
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

func (p jsPublisher) Publish(ctx context.Context, subject string, data []byte) error {
	_, err := p.js.Publish(ctx, subject, data)
	return err
}
