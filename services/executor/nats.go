package main

import (
	"context"
	"fmt"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	commandStreamName = "LAB_COMMANDS"
	resultStreamName  = "LAB_RESULTS"
	commandSubject    = "lab.command."
)

// JobCommand is what the executor sends a driver. The driver's copy lives in
// services/driver/messages.go; the two must agree on the JSON.
type JobCommand struct {
	JobID    string `json:"job_id"`
	RunID    string `json:"run_id"`
	StepName string `json:"step_name"`
	Device   string `json:"device"`
}

// commandPublisher sends a command to a subject.
type commandPublisher interface {
	Publish(ctx context.Context, subject string, data []byte) error
}

type jsCommandPublisher struct {
	js jetstream.JetStream
}

func (p jsCommandPublisher) Publish(ctx context.Context, subject string, data []byte) error {
	_, err := p.js.Publish(ctx, subject, data)
	return err
}

// connectStreams creates the streams the drivers talk over and returns a publisher for commands.
func connectStreams(ctx context.Context, nc *nats.Conn) (commandPublisher, error) {
	js, err := jetstream.New(nc)
	if err != nil {
		return nil, fmt.Errorf("jetstream: %w", err)
	}
	for _, cfg := range []jetstream.StreamConfig{
		{Name: commandStreamName, Subjects: []string{commandSubject + ">"}, Retention: jetstream.WorkQueuePolicy},
		{Name: resultStreamName, Subjects: []string{"lab.result.>"}},
	} {
		if _, err := js.CreateOrUpdateStream(ctx, cfg); err != nil {
			return nil, fmt.Errorf("stream %s: %w", cfg.Name, err)
		}
	}
	return jsCommandPublisher{js: js}, nil
}
