// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package router

import (
	"context"
	"testing"
	"time"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/snake"
)

// The router provisions the two streams after the Snake did, so its
// configuration is the one that stays. It must carry the configured limits: a
// router with its own took the size limit off both streams at every start, and
// the bus store grew until the messages were 24 hours old.
func TestConfigureJetStream_KeepsTheStreamLimits(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	snk, err := snake.NewServer(ctx, snake.Config{
		Port:           -1,
		StoreDir:       t.TempDir(),
		StreamName:     "flux-msg",
		StreamSubjects: []string{"flux.msg.>"},
		StreamMaxAge:   2 * time.Hour,
		StreamMaxBytes: 1 << 20,
	})
	require.NoError(t, err)
	t.Cleanup(snk.Shutdown)
	require.NoError(t, snk.ProvisionStream(ctx, "flux-telemetry", []string{"flux.telemetry.>"}))

	nc, err := nats.Connect(snk.ClientURL())
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)

	r, err := NewRouter(watermill.NopLogger{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Close() })
	require.NoError(t, r.ConfigureJetStream(JetStreamSetup{
		URL:               snk.ClientURL(),
		BusinessStream:    "flux-msg",
		BusinessSubjects:  []string{"flux.msg.>"},
		TelemetryStream:   "flux-telemetry",
		TelemetrySubjects: []string{"flux.telemetry.>"},
		MaxAge:            2 * time.Hour,
		MaxBytes:          1 << 20,
	}, watermill.NopLogger{}))

	for _, name := range []string{"flux-msg", "flux-telemetry"} {
		s, err := js.Stream(ctx, name)
		require.NoError(t, err)
		assert.Equal(t, 2*time.Hour, s.CachedInfo().Config.MaxAge, name)
		assert.Equal(t, int64(1<<20), s.CachedInfo().Config.MaxBytes, name)
	}
}
