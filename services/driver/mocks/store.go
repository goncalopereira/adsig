package mocks

import (
	"context"
	"fmt"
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

func (s *Store) Get(ctx context.Context, key string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, ok := s.Objects[key]
	if !ok {
		return nil, fmt.Errorf("get %s: not found", key)
	}
	return data, nil
}

func (s *Store) Exists(ctx context.Context, key string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.Objects[key]
	return ok, nil
}

func (s *Store) Ref(key string) string {
	return "s3://" + s.bucket + "/" + key
}
