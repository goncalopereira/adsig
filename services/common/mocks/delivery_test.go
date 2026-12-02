package mocks

import (
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
)

type DeliverySuite struct {
	suite.Suite
}

func TestDeliverySuite(t *testing.T) {
	suite.Run(t, new(DeliverySuite))
}

func (s *DeliverySuite) TestAckSettlesOnce() {
	d := NewDelivery("lab.command.plate-reader-1", []byte("cmd"))

	s.Require().Equal([]byte("cmd"), d.Data())
	s.Require().NoError(d.Ack())
	s.Require().Equal("acked", d.Disposition())
	s.Require().Error(d.Nak(time.Second), "a second settle must fail")
	s.Require().Equal("acked", d.Disposition())
}

func (s *DeliverySuite) TestNakRecordsDelay() {
	d := NewDelivery("lab.command.plate-reader-1", nil)

	s.Require().NoError(d.Nak(10 * time.Second))

	s.Require().Equal("naked", d.Disposition())
	s.Require().Equal(10*time.Second, d.NakDelay())
}

func (s *DeliverySuite) TestTermRecordsDisposition() {
	d := NewDelivery("lab.command.plate-reader-1", nil)

	s.Require().NoError(d.Term())

	s.Require().Equal("termed", d.Disposition())
}

func (s *DeliverySuite) TestRedeliverCountsDeliveries() {
	first := NewDelivery("lab.command.plate-reader-1", []byte("cmd"))
	second := first.Redeliver()

	s.Require().Equal(uint64(1), first.NumDelivered)
	s.Require().Equal(uint64(2), second.NumDelivered)
	s.Require().Equal([]byte("cmd"), second.Data())
	s.Require().Empty(second.Disposition())
}
