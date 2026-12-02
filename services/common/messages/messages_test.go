package messages

import (
	"testing"

	"github.com/stretchr/testify/suite"
)

type MessagesSuite struct {
	suite.Suite
}

func TestMessagesSuite(t *testing.T) {
	suite.Run(t, new(MessagesSuite))
}

func (s *MessagesSuite) TestSubjectsAndStreams() {
	s.Require().Equal("lab.command.plate-reader-1", CommandSubject("plate-reader-1"))
	s.Require().Equal("lab.result.plate-reader-1", ResultSubject("plate-reader-1"))
	s.Require().Equal("LAB_COMMANDS", CommandStream)
	s.Require().Equal("LAB_RESULTS", ResultStream)
	s.Require().Equal("lab.command.>", CommandFilter)
	s.Require().Equal("lab.result.>", ResultFilter)
}

func (s *MessagesSuite) TestDataKey() {
	cmd := JobCommand{JobID: "run-1-read", RunID: "run-1", StepName: "read", Device: "plate-reader-1"}

	s.Require().Equal("runs/run-1/steps/read/run-1-read", DataKey(cmd))
}
