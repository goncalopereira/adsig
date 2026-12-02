package bus

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
)

type fakeMsg struct {
	jetstream.Msg
	data     []byte
	acked    int
	termed   int
	naked    bool
	nakDelay time.Duration
}

func (m *fakeMsg) Data() []byte { return m.data }
func (m *fakeMsg) Ack() error   { m.acked++; return nil }
func (m *fakeMsg) Term() error  { m.termed++; return nil }
func (m *fakeMsg) NakWithDelay(d time.Duration) error {
	m.naked = true
	m.nakDelay = d
	return nil
}

type fakeConsumeContext struct {
	jetstream.ConsumeContext
	stopped bool
}

func (c *fakeConsumeContext) Stop() { c.stopped = true }

type fakeConsumer struct {
	jetstream.Consumer
	cc   *fakeConsumeContext
	msgs []*fakeMsg
}

func (c *fakeConsumer) Consume(handler jetstream.MessageHandler, _ ...jetstream.PullConsumeOpt) (jetstream.ConsumeContext, error) {
	for _, m := range c.msgs {
		handler(m)
	}
	return c.cc, nil
}

type fakeJS struct {
	jetstream.JetStream
	cons      *fakeConsumer
	gotStream string
	gotCfg    jetstream.ConsumerConfig
	published []string
	pubErr    error
}

func (j *fakeJS) CreateOrUpdateConsumer(_ context.Context, stream string, cfg jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	j.gotStream = stream
	j.gotCfg = cfg
	return j.cons, nil
}

func (j *fakeJS) Publish(_ context.Context, subject string, _ []byte, _ ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	if j.pubErr != nil {
		return nil, j.pubErr
	}
	j.published = append(j.published, subject)
	return &jetstream.PubAck{}, nil
}

func TestBus(t *testing.T) {
	natsDown := errors.New("nats down")

	cases := []struct {
		name string
		run  func(t *testing.T)
	}{
		{"publisher sends to subject", func(t *testing.T) {
			js := &fakeJS{}
			p := JetStreamPublisher{JS: js}

			require.NoError(t, p.Publish(context.Background(), "lab.command.plate-reader-1", []byte("{}")))

			require.Equal(t, []string{"lab.command.plate-reader-1"}, js.published)
		}},
		{"publisher returns error", func(t *testing.T) {
			p := JetStreamPublisher{JS: &fakeJS{pubErr: natsDown}}

			err := p.Publish(context.Background(), "lab.result.plate-reader-1", []byte("{}"))

			require.ErrorIs(t, err, natsDown)
		}},
		{"new consumer uses stream and config", func(t *testing.T) {
			js := &fakeJS{cons: &fakeConsumer{cc: &fakeConsumeContext{}}}
			cfg := jetstream.ConsumerConfig{Durable: "executor-results"}

			_, err := NewConsumer(context.Background(), js, "LAB_RESULTS", cfg)

			require.NoError(t, err)
			require.Equal(t, "LAB_RESULTS", js.gotStream)
			require.Equal(t, "executor-results", js.gotCfg.Durable)
		}},
		{"consume settles each message", func(t *testing.T) {
			acked := &fakeMsg{data: []byte("ack")}
			naked := &fakeMsg{data: []byte("nak")}
			termed := &fakeMsg{data: []byte("term")}
			cc := &fakeConsumeContext{}
			cons := Consumer{cons: &fakeConsumer{cc: cc, msgs: []*fakeMsg{acked, naked, termed}}}

			stop, err := cons.Consume(func(m Message) {
				switch string(m.Data()) {
				case "ack":
					require.NoError(t, m.Ack())
				case "nak":
					require.NoError(t, m.Nak(time.Second))
				case "term":
					require.NoError(t, m.Term())
				}
			})
			require.NoError(t, err)
			stop()

			require.Equal(t, 1, acked.acked)
			require.True(t, naked.naked)
			require.Equal(t, time.Second, naked.nakDelay)
			require.Equal(t, 1, termed.termed)
			require.True(t, cc.stopped)
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, tc.run)
	}
}
