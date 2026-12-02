package bus

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/suite"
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

type BusSuite struct {
	suite.Suite
}

func TestBusSuite(t *testing.T) {
	suite.Run(t, new(BusSuite))
}

func (s *BusSuite) TestPublisherSendsToSubject() {
	js := &fakeJS{}
	p := JetStreamPublisher{JS: js}

	s.Require().NoError(p.Publish(context.Background(), "lab.command.plate-reader-1", []byte("{}")))

	s.Require().Equal([]string{"lab.command.plate-reader-1"}, js.published)
}

func (s *BusSuite) TestPublisherReturnsError() {
	down := errors.New("nats down")
	p := JetStreamPublisher{JS: &fakeJS{pubErr: down}}

	err := p.Publish(context.Background(), "lab.result.plate-reader-1", []byte("{}"))

	s.Require().ErrorIs(err, down)
}

func (s *BusSuite) TestNewConsumerUsesStreamAndConfig() {
	js := &fakeJS{cons: &fakeConsumer{cc: &fakeConsumeContext{}}}
	cfg := jetstream.ConsumerConfig{Durable: "executor-results"}

	_, err := NewConsumer(context.Background(), js, "LAB_RESULTS", cfg)

	s.Require().NoError(err)
	s.Require().Equal("LAB_RESULTS", js.gotStream)
	s.Require().Equal("executor-results", js.gotCfg.Durable)
}

func (s *BusSuite) TestConsumeSettlesEachMessage() {
	acked := &fakeMsg{data: []byte("ack")}
	naked := &fakeMsg{data: []byte("nak")}
	termed := &fakeMsg{data: []byte("term")}
	cc := &fakeConsumeContext{}
	cons := Consumer{cons: &fakeConsumer{cc: cc, msgs: []*fakeMsg{acked, naked, termed}}}

	stop, err := cons.Consume(func(m Message) {
		switch string(m.Data()) {
		case "ack":
			s.Require().NoError(m.Ack())
		case "nak":
			s.Require().NoError(m.Nak(time.Second))
		case "term":
			s.Require().NoError(m.Term())
		}
	})
	s.Require().NoError(err)
	stop()

	s.Require().Equal(1, acked.acked)
	s.Require().True(naked.naked)
	s.Require().Equal(time.Second, naked.nakDelay)
	s.Require().Equal(1, termed.termed)
	s.Require().True(cc.stopped)
}
