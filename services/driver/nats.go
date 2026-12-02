package main

import (
	"context"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/automata-tech/distributed-systems-interview/services/common/bus"
	"github.com/automata-tech/distributed-systems-interview/services/common/messages"
)

// Delivery is one command as the adapter sees it.
type Delivery = bus.Message

// consumer hands each command to handler until the returned stop function is called.
type consumer interface {
	Consume(handler func(Delivery)) (func(), error)
}

// connectCommands subscribes this device to its commands and returns a publisher for results.
func connectCommands(ctx context.Context, nc *nats.Conn, device string) (consumer, bus.Publisher, error) {
	js, err := jetstream.New(nc)
	if err != nil {
		return nil, nil, err
	}
	cons, err := bus.NewConsumer(ctx, js, messages.CommandStream, commandConsumerConfig(device))
	if err != nil {
		return nil, nil, err
	}
	return cons, bus.JetStreamPublisher{JS: js}, nil
}

func commandConsumerConfig(device string) jetstream.ConsumerConfig {
	return jetstream.ConsumerConfig{
		Durable:       "driver-" + device,
		FilterSubject: messages.CommandSubject(device),
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       5 * time.Minute,
		MaxDeliver:    -1,
	}
}
