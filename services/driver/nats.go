package main

import (
	"context"

	"github.com/nats-io/nats.go"
)

type subscriber interface {
	Subscribe(subject string, cb nats.MsgHandler) (unsubscriber, error)
}

type unsubscriber interface {
	Unsubscribe() error
}

type natsSubscriber struct {
	nc *nats.Conn
}

func (s natsSubscriber) Subscribe(subject string, cb nats.MsgHandler) (unsubscriber, error) {
	sub, err := s.nc.Subscribe(subject, cb)
	if err != nil {
		return nil, err
	}
	return sub, nil
}

type natsPublisher struct {
	nc *nats.Conn
}

func (p natsPublisher) Publish(_ context.Context, subject string, data []byte) error {
	return p.nc.Publish(subject, data)
}
