package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/automata-tech/distributed-systems-interview/services/common/bus"
	"github.com/automata-tech/distributed-systems-interview/services/common/messages"
)

const resultConsumer = "executor-results"

// connectStreams creates the streams the drivers talk over and returns the JetStream handle.
func connectStreams(ctx context.Context, nc *nats.Conn) (jetstream.JetStream, error) {
	js, err := jetstream.New(nc)
	if err != nil {
		return nil, fmt.Errorf("jetstream: %w", err)
	}
	if err := ensureStreams(ctx, js); err != nil {
		return nil, err
	}
	return js, nil
}

// ensureStreams creates or updates the streams the drivers talk over.
func ensureStreams(ctx context.Context, js jetstream.JetStream) error {
	for _, cfg := range []jetstream.StreamConfig{
		{Name: messages.CommandStream, Subjects: []string{messages.CommandFilter}, Retention: jetstream.WorkQueuePolicy},
		{Name: messages.ResultStream, Subjects: []string{messages.ResultFilter}},
	} {
		if _, err := js.CreateOrUpdateStream(ctx, cfg); err != nil {
			return fmt.Errorf("stream %s: %w", cfg.Name, err)
		}
	}
	return nil
}

// subscribeResults consumes results durably. A result is acked only when handle
// returns nil; otherwise it is redelivered.
func subscribeResults(ctx context.Context, js jetstream.JetStream, handle func(context.Context, []byte) error) (func(), error) {
	cons, err := bus.NewConsumer(ctx, js, messages.ResultStream, jetstream.ConsumerConfig{
		Durable:    resultConsumer,
		AckPolicy:  jetstream.AckExplicitPolicy,
		AckWait:    5 * time.Minute,
		MaxDeliver: -1,
	})
	if err != nil {
		return nil, fmt.Errorf("result consumer: %w", err)
	}
	return cons.Consume(func(m bus.Message) {
		if err := handle(ctx, m.Data()); err != nil {
			log.Printf("executor: result not applied, will be redelivered: %v", err)
			return
		}
		if err := m.Ack(); err != nil {
			log.Printf("executor: ack result: %v", err)
		}
	})
}
