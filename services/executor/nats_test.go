package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/automata-tech/distributed-systems-interview/services/common/messages"
)

type fakeMsg struct {
	jetstream.Msg
	data  []byte
	acked int
}

func (m *fakeMsg) Data() []byte { return m.data }
func (m *fakeMsg) Ack() error   { m.acked++; return nil }

type fakeConsumeContext struct {
	jetstream.ConsumeContext
}

func (c *fakeConsumeContext) Stop() {}

type fakeConsumer struct {
	jetstream.Consumer
	msgs []*fakeMsg
}

func (c *fakeConsumer) Consume(handler jetstream.MessageHandler, _ ...jetstream.PullConsumeOpt) (jetstream.ConsumeContext, error) {
	for _, m := range c.msgs {
		handler(m)
	}
	return &fakeConsumeContext{}, nil
}

type fakeJS struct {
	jetstream.JetStream
	streams    []jetstream.StreamConfig
	streamErr  error
	consStream string
	consCfg    jetstream.ConsumerConfig
	cons       *fakeConsumer
}

func (j *fakeJS) CreateOrUpdateStream(_ context.Context, cfg jetstream.StreamConfig) (jetstream.Stream, error) {
	j.streams = append(j.streams, cfg)
	return nil, j.streamErr
}

func (j *fakeJS) CreateOrUpdateConsumer(_ context.Context, stream string, cfg jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	j.consStream = stream
	j.consCfg = cfg
	return j.cons, nil
}

func TestEnsureStreams(t *testing.T) {
	cases := []struct {
		name string
		run  func(t *testing.T)
	}{
		{"creates command and result streams", func(t *testing.T) {
			js := &fakeJS{}

			require.NoError(t, ensureStreams(context.Background(), js))

			require.Len(t, js.streams, 2)
			require.Equal(t, messages.CommandStream, js.streams[0].Name)
			require.Equal(t, []string{messages.CommandFilter}, js.streams[0].Subjects)
			require.Equal(t, jetstream.WorkQueuePolicy, js.streams[0].Retention)
			require.Equal(t, messages.ResultStream, js.streams[1].Name)
			require.Equal(t, []string{messages.ResultFilter}, js.streams[1].Subjects)
		}},
		{"stream failure is returned", func(t *testing.T) {
			js := &fakeJS{streamErr: errors.New("nats down")}

			err := ensureStreams(context.Background(), js)

			require.ErrorIs(t, err, js.streamErr)
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, tc.run)
	}
}

func TestSubscribeResults(t *testing.T) {
	cases := []struct {
		name      string
		handleErr error
		wantAcks  int
	}{
		{name: "acks a result the handler accepts", wantAcks: 1},
		{name: "does not ack a result the handler rejects", handleErr: errors.New("db down"), wantAcks: 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			msg := &fakeMsg{data: []byte(`{"status":"completed"}`)}
			js := &fakeJS{cons: &fakeConsumer{msgs: []*fakeMsg{msg}}}
			var got []byte
			handle := func(_ context.Context, data []byte) error {
				got = data
				return tc.handleErr
			}

			stop, err := subscribeResults(context.Background(), js, handle)

			require.NoError(t, err)
			stop()
			require.Equal(t, messages.ResultStream, js.consStream)
			require.Equal(t, resultConsumer, js.consCfg.Durable)
			require.Equal(t, jetstream.AckExplicitPolicy, js.consCfg.AckPolicy)
			require.Equal(t, -1, js.consCfg.MaxDeliver)
			require.Equal(t, 5*time.Minute, js.consCfg.AckWait)
			require.Equal(t, msg.data, got)
			require.Equal(t, tc.wantAcks, msg.acked)
		})
	}
}
