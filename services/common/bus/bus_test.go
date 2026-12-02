package bus

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/automata-tech/distributed-systems-interview/services/common/mocks"
)

func TestBus(t *testing.T) {
	natsDown := errors.New("nats down")

	cases := []struct {
		name string
		run  func(t *testing.T)
	}{
		{"durable config is explicit and unlimited", func(t *testing.T) {
			cfg := DurableConfig("executor-results", "lab.result.>")

			require.Equal(t, "executor-results", cfg.Durable)
			require.Equal(t, "lab.result.>", cfg.FilterSubject)
			require.Equal(t, jetstream.AckExplicitPolicy, cfg.AckPolicy)
			require.Equal(t, 5*time.Minute, cfg.AckWait)
			require.Equal(t, -1, cfg.MaxDeliver)
		}},
		{"ack wait is 5 minutes unless ACK_WAIT overrides it", func(t *testing.T) {
			t.Setenv("ACK_WAIT", "")
			require.Equal(t, 5*time.Minute, DurableConfig("d", "").AckWait)
			t.Setenv("ACK_WAIT", "10s")
			require.Equal(t, 10*time.Second, DurableConfig("d", "").AckWait)
		}},
		{"a bad ACK_WAIT is rejected at startup, not ignored", func(t *testing.T) {
			t.Setenv("ACK_WAIT", "soon")
			require.Error(t, ValidateAckWait())
			t.Setenv("ACK_WAIT", "-5s")
			require.Error(t, ValidateAckWait())
			t.Setenv("ACK_WAIT", "30s")
			require.NoError(t, ValidateAckWait())
		}},
		{"publisher sends to subject", func(t *testing.T) {
			js := &mocks.FakeJetStream{}
			p := JetStreamPublisher{JS: js}

			require.NoError(t, p.Publish(context.Background(), "lab.command.plate-reader-1", []byte("{}")))

			require.Equal(t, []string{"lab.command.plate-reader-1"}, js.Published)
		}},
		{"publisher returns error", func(t *testing.T) {
			p := JetStreamPublisher{JS: &mocks.FakeJetStream{PublishErr: natsDown}}

			err := p.Publish(context.Background(), "lab.result.plate-reader-1", []byte("{}"))

			require.ErrorIs(t, err, natsDown)
		}},
		{"new consumer uses stream and config", func(t *testing.T) {
			js := &mocks.FakeJetStream{Cons: &mocks.FakeConsumer{}}
			cfg := jetstream.ConsumerConfig{Durable: "executor-results"}

			_, err := NewConsumer(context.Background(), js, "LAB_RESULTS", cfg)

			require.NoError(t, err)
			require.Equal(t, "LAB_RESULTS", js.ConsStream)
			require.Equal(t, "executor-results", js.ConsCfg.Durable)
		}},
		{"consume settles each message", func(t *testing.T) {
			acked := mocks.NewDelivery("lab.command.plate-reader-1", []byte("ack"))
			naked := mocks.NewDelivery("lab.command.plate-reader-1", []byte("nak"))
			termed := mocks.NewDelivery("lab.command.plate-reader-1", []byte("term"))
			cc := &mocks.FakeConsumeContext{}
			cons := Consumer{cons: &mocks.FakeConsumer{CC: cc, Msgs: []*mocks.Delivery{acked, naked, termed}}}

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

			require.Equal(t, "acked", acked.Disposition())
			require.Equal(t, "naked", naked.Disposition())
			require.Equal(t, time.Second, naked.NakDelay())
			require.Equal(t, "termed", termed.Disposition())
			require.True(t, cc.Stopped)
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, tc.run)
	}
}
