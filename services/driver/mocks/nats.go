package mocks

import (
	"context"
	"sync"

	"github.com/stretchr/testify/mock"
)

type Message struct {
	Subject string
	Data    []byte
}

// NATSPublisher records every publish in memory and returns what it is told to.
type NATSPublisher struct {
	mock.Mock
	mu       sync.Mutex
	Messages []Message
}

func NewNATSPublisher() *NATSPublisher {
	return &NATSPublisher{}
}

func (p *NATSPublisher) Publish(ctx context.Context, subject string, data []byte) error {
	args := p.Called(ctx, subject, data)
	p.mu.Lock()
	p.Messages = append(p.Messages, Message{Subject: subject, Data: data})
	p.mu.Unlock()
	return args.Error(0)
}
