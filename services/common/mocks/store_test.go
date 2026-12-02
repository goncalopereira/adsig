package mocks

import (
	"context"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"
)

type StoreSuite struct {
	suite.Suite
	ctx   context.Context
	store *Store
}

func TestStoreSuite(t *testing.T) {
	suite.Run(t, new(StoreSuite))
}

func (s *StoreSuite) SetupTest() {
	s.ctx = context.Background()
	s.store = NewStore("lab-data")
}

func (s *StoreSuite) TestPutGetExistsRef() {
	s.store.On("Put", mock.Anything, "runs/run-1/steps/read/job", mock.Anything).Return("", nil).Once()

	ref, err := s.store.Put(s.ctx, "runs/run-1/steps/read/job", []byte("data"))
	s.Require().NoError(err)
	s.Require().Equal("s3://lab-data/runs/run-1/steps/read/job", ref)

	ok, err := s.store.Exists(s.ctx, "runs/run-1/steps/read/job")
	s.Require().NoError(err)
	s.Require().True(ok)

	data, err := s.store.Get(s.ctx, "runs/run-1/steps/read/job")
	s.Require().NoError(err)
	s.Require().Equal([]byte("data"), data)

	s.Require().Equal("s3://lab-data/runs/run-1/steps/read/job", s.store.Ref("runs/run-1/steps/read/job"))
}

func (s *StoreSuite) TestMissingObject() {
	ok, err := s.store.Exists(s.ctx, "missing")
	s.Require().NoError(err)
	s.Require().False(ok)

	_, err = s.store.Get(s.ctx, "missing")
	s.Require().Error(err)
}
