package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/automata-tech/distributed-systems-interview/services/common/messages"
	"github.com/automata-tech/distributed-systems-interview/services/common/mocks"
)

func TestEnsureStreams(t *testing.T) {
	cases := []struct {
		name string
		run  func(t *testing.T)
	}{
		{"creates command and result streams", func(t *testing.T) {
			js := &mocks.FakeJetStream{}

			require.NoError(t, ensureStreams(context.Background(), js))

			require.Len(t, js.Streams, 2)
			require.Equal(t, messages.CommandStream, js.Streams[0].Name)
			require.Equal(t, []string{messages.CommandFilter}, js.Streams[0].Subjects)
			require.Equal(t, jetstream.WorkQueuePolicy, js.Streams[0].Retention)
			require.Equal(t, messages.ResultStream, js.Streams[1].Name)
			require.Equal(t, []string{messages.ResultFilter}, js.Streams[1].Subjects)
		}},
		{"stream failure is returned", func(t *testing.T) {
			streamErr := errors.New("nats down")
			js := &mocks.FakeJetStream{StreamErr: streamErr}

			err := ensureStreams(context.Background(), js)

			require.ErrorIs(t, err, streamErr)
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, tc.run)
	}
}

func TestSubscribeResults(t *testing.T) {
	cases := []struct {
		name            string
		handleErr       error
		wantDisposition string
	}{
		{name: "acks a result the handler accepts", wantDisposition: "acked"},
		{name: "does not ack a result the handler rejects", handleErr: errors.New("db down"), wantDisposition: ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			msg := mocks.NewDelivery("lab.result.plate-reader-1", []byte(`{"status":"completed"}`))
			js := &mocks.FakeJetStream{Cons: &mocks.FakeConsumer{Msgs: []*mocks.Delivery{msg}}}
			var got []byte
			handle := func(_ context.Context, data []byte) error {
				got = data
				return tc.handleErr
			}

			stop, err := subscribeResults(context.Background(), js, handle)

			require.NoError(t, err)
			stop()
			require.Equal(t, messages.ResultStream, js.ConsStream)
			require.Equal(t, resultConsumer, js.ConsCfg.Durable)
			require.Equal(t, jetstream.AckExplicitPolicy, js.ConsCfg.AckPolicy)
			require.Equal(t, -1, js.ConsCfg.MaxDeliver)
			require.Equal(t, 5*time.Minute, js.ConsCfg.AckWait)
			require.Equal(t, msg.Data(), got)
			require.Equal(t, tc.wantDisposition, msg.Disposition())
		})
	}
}
