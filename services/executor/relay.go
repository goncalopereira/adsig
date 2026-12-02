package main

import (
	"context"
	"log"
	"time"
)

const (
	// outboxBatch is how many outbox rows one pass sends.
	outboxBatch = 100
	// relayInterval is how often the relay looks for rows, even without a wake.
	relayInterval = time.Second
)

// runRelay sends outbox rows until ctx ends. It runs a pass when woken and on a
// timer, so a row that failed to send is retried without any new work.
func (e *Executor) runRelay(ctx context.Context) {
	defer close(e.relayDone)
	ticker := time.NewTicker(relayInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-e.wake:
		case <-ticker.C:
		}
		if err := e.advanceDue(ctx); err != nil && ctx.Err() == nil {
			log.Printf("executor: relay: retries: %v", err)
		}
		if err := e.dispatchPending(ctx); err != nil && ctx.Err() == nil {
			log.Printf("executor: relay: %v", err)
		}
	}
}
