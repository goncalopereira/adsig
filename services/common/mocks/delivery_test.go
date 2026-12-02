package mocks

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestDelivery(t *testing.T) {
	cases := []struct {
		name string
		run  func(t *testing.T)
	}{
		{"ack settles once", func(t *testing.T) {
			d := NewDelivery("lab.command.plate-reader-1", []byte("cmd"))

			require.Equal(t, []byte("cmd"), d.Data())
			require.NoError(t, d.Ack())
			require.Equal(t, "acked", d.Disposition())
			require.Error(t, d.Nak(time.Second), "a second settle must fail")
			require.Equal(t, "acked", d.Disposition())
		}},
		{"nak records delay", func(t *testing.T) {
			d := NewDelivery("lab.command.plate-reader-1", nil)

			require.NoError(t, d.Nak(10*time.Second))

			require.Equal(t, "naked", d.Disposition())
			require.Equal(t, 10*time.Second, d.NakDelay())
		}},
		{"term records disposition", func(t *testing.T) {
			d := NewDelivery("lab.command.plate-reader-1", nil)

			require.NoError(t, d.Term())

			require.Equal(t, "termed", d.Disposition())
		}},
		{"redeliver counts deliveries", func(t *testing.T) {
			first := NewDelivery("lab.command.plate-reader-1", []byte("cmd"))
			second := first.Redeliver()

			require.Equal(t, uint64(1), first.NumDelivered)
			require.Equal(t, uint64(2), second.NumDelivered)
			require.Equal(t, []byte("cmd"), second.Data())
			require.Empty(t, second.Disposition())
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, tc.run)
	}
}
