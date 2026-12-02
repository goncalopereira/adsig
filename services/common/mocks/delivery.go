package mocks

import (
	"fmt"
	"sync"
	"time"
)

// Delivery is one message, with the ack decision recorded. It is what the driver
// sees as a delivery; FakeConsumer wraps it for the NATS consumer.
type Delivery struct {
	subject      string
	NumDelivered uint64

	payload     []byte
	mu          sync.Mutex
	disposition string
	nakDelay    time.Duration
}

func NewDelivery(subject string, data []byte) *Delivery {
	return &Delivery{subject: subject, payload: data, NumDelivered: 1}
}

func (d *Delivery) Subject() string {
	return d.subject
}

func (d *Delivery) Data() []byte {
	return d.payload
}

// Redeliver is the same message again, one delivery later, as after AckWait or a Nak.
func (d *Delivery) Redeliver() *Delivery {
	return &Delivery{subject: d.subject, payload: d.payload, NumDelivered: d.NumDelivered + 1}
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
