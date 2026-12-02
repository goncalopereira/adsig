package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	commonMocks "github.com/automata-tech/distributed-systems-interview/services/common/mocks"
)

// startRelay runs the relay the way Start does. The returned function stops it
// the way Close does, and waits, so no goroutine touches the fakes afterwards.
func startRelay(ex *Executor) func() {
	ctx, cancel := context.WithCancel(context.Background())
	ex.stopRelay = cancel
	ex.relayDone = make(chan struct{})
	go ex.runRelay(ctx)
	return func() {
		cancel()
		<-ex.relayDone
	}
}

func TestRelaySendsOnWake(t *testing.T) {
	read := stepRow{Name: "read", DeviceID: "plate-reader-1", DependsOn: []string{}, Status: StepPending}
	repo := &fakeRepo{run: runRow{ID: "run-1", Status: RunPending}, steps: []stepRow{read}}
	sent := make(chan struct{}, 1)
	pub := commonMocks.NewPublisher()
	pub.On("Publish", mock.Anything, "lab.command.plate-reader-1", mock.Anything).
		Return(nil).Run(func(mock.Arguments) { sent <- struct{}{} }).Once()
	ex := &Executor{repo: repo, pub: pub, wake: make(chan struct{}, 1)}

	_, err := ex.StartRun(context.Background(), "run-1")
	require.NoError(t, err)
	stop := startRelay(ex)

	select {
	case <-sent:
	case <-time.After(2 * time.Second):
		t.Fatal("relay did not send the woken row")
	}
	stop()
	require.Len(t, pub.Published, 1)
}

func TestRelayRetriesAfterFailedSend(t *testing.T) {
	read := stepRow{Name: "read", DeviceID: "plate-reader-1", DependsOn: []string{}, Status: StepPending}
	repo := &fakeRepo{run: runRow{ID: "run-1", Status: RunPending}, steps: []stepRow{read}}
	sent := make(chan struct{}, 1)
	pub := commonMocks.NewPublisher()
	pub.On("Publish", mock.Anything, mock.Anything, mock.Anything).
		Return(errors.New("nats down")).Once()
	pub.On("Publish", mock.Anything, mock.Anything, mock.Anything).
		Return(nil).Run(func(mock.Arguments) { sent <- struct{}{} }).Once()
	ex := &Executor{repo: repo, pub: pub, wake: make(chan struct{}, 1)}

	_, err := ex.StartRun(context.Background(), "run-1")
	require.NoError(t, err)
	stop := startRelay(ex)

	select {
	case <-sent:
	case <-time.After(3 * time.Second):
		t.Fatal("relay did not retry the failed send")
	}
	stop()
	require.Len(t, pub.Published, 1)
	require.Empty(t, repo.pending)
}

func TestRelayStopsOnClose(t *testing.T) {
	ex := &Executor{repo: &fakeRepo{}, pub: commonMocks.NewPublisher(), wake: make(chan struct{}, 1)}
	stop := startRelay(ex)

	done := make(chan struct{})
	go func() {
		stop()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("relay did not stop")
	}
}
