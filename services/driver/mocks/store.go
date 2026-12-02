package mocks

import (
	"context"
	"sync"

	"github.com/stretchr/testify/mock"
)

// Store records every object in memory, keyed by object key.
type Store struct {
	mock.Mock
	mu      sync.Mutex
	bucket  string
	Objects map[string][]byte
}

func NewStore(bucket string) *Store {
	return &Store{bucket: bucket, Objects: map[string][]byte{}}
}

func (s *Store) Put(ctx context.Context, key string, data []byte) (string, error) {
	args := s.Called(ctx, key, data)
	if err := args.Error(1); err != nil {
		return "", err
	}
	s.mu.Lock()
	s.Objects[key] = data
	s.mu.Unlock()
	return "s3://" + s.bucket + "/" + key, nil
}
