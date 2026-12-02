package main

import (
	"testing"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
)

func TestCommandConsumerConfig(t *testing.T) {
	cfg := commandConsumerConfig("plate-reader-1")

	require.Equal(t, "driver-plate-reader-1", cfg.Durable)
	require.Equal(t, "lab.command.plate-reader-1", cfg.FilterSubject)
	require.Equal(t, jetstream.AckExplicitPolicy, cfg.AckPolicy)
	require.Equal(t, -1, cfg.MaxDeliver)
}
