package main

import (
	"context"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/automata-tech/distributed-systems-interview/services/common/bus"
	"github.com/automata-tech/distributed-systems-interview/services/common/messages"
)

// consumer hands each command to handler until the returned stop function is called.
type consumer interface {
	Consume(handler func(bus.Message)) (func(), error)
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
	return bus.DurableConfig("driver-"+device, messages.CommandSubject(device))
}
