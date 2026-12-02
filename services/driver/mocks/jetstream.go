package mocks

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/mock"
)

type Message struct {
	Subject string
	Data    []byte
}

// JetStream records publishes in memory and returns a PubAck for each one.
type JetStream struct {
	mock.Mock
	mu        sync.Mutex
	stream    string
	seq       uint64
	Published []Message
}

func NewJetStream(stream string) *JetStream {
	return &JetStream{stream: stream}
}

func (j *JetStream) Publish(ctx context.Context, subject string, data []byte) (*jetstream.PubAck, error) {
	args := j.Called(ctx, subject, data)
	if err := args.Error(0); err != nil {
		return nil, err
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	j.seq++
	j.Published = append(j.Published, Message{Subject: subject, Data: data})
	return &jetstream.PubAck{Stream: j.stream, Sequence: j.seq}, nil
}

// Delivery is one message handed to a consumer, with the ack decision recorded.
type Delivery struct {
	Subject      string
	NumDelivered uint64

	payload     []byte
	mu          sync.Mutex
	disposition string
	nakDelay    time.Duration
}

func NewDelivery(subject string, data []byte) *Delivery {
	return &Delivery{Subject: subject, payload: data, NumDelivered: 1}
}

func (d *Delivery) Data() []byte {
	return d.payload
}

// Redeliver is the same message again, one delivery later, as after AckWait or a Nak.
func (d *Delivery) Redeliver() *Delivery {
	return &Delivery{Subject: d.Subject, payload: d.payload, NumDelivered: d.NumDelivered + 1}
}

func (d *Delivery) Ack() error {
	return d.settle("acked", 0)
}

func (d *Delivery) Nak(delay time.Duration) error {
	return d.settle("naked", delay)
}

func (d *Delivery) Term() error {
	return d.settle("termed", 0)
}

func (d *Delivery) Disposition() string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.disposition
}

func (d *Delivery) NakDelay() time.Duration {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.nakDelay
}

func (d *Delivery) settle(disposition string, delay time.Duration) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.disposition != "" {
		return fmt.Errorf("delivery already %s", d.disposition)
	}
	d.disposition = disposition
	d.nakDelay = delay
	return nil
}
