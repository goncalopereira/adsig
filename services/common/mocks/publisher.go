package mocks

import (
	"context"
	"sync"

	"github.com/stretchr/testify/mock"
)

// Message is one publish recorded by Publisher.
type Message struct {
	Subject string
	Data    []byte
}

// Publisher records publishes in memory. Expectations can be set with On.
type Publisher struct {
	mock.Mock
	mu        sync.Mutex
	Published []Message
}

func NewPublisher() *Publisher {
	return &Publisher{}
}

func (p *Publisher) Publish(ctx context.Context, subject string, data []byte) error {
	args := p.Called(ctx, subject, data)
	if err := args.Error(0); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.Published = append(p.Published, Message{Subject: subject, Data: data})
	return nil
}
