// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package ingest

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/bus"
	"github.com/jaab-tech/fluxrig/pkg/store/duckdb"
)

// What reaches the stream while no Mixer reads it is stored by the next start,
// once, and what was there before the first start is left alone.
func TestTelemetrySink_StoresWhatArrivedWhileItWasDown(t *testing.T) {
	js := startTelemetryStream(t)
	store := mixerStore(t)
	dir := t.TempDir()
	start := func() func() {
		b := bus.NewNatsBus("flux-telemetry")
		require.NoError(t, b.Connect(js.Conn().ConnectedUrl(), bus.ConnectOptions{Name: "mixer-t", ConnectTimeout: 5 * time.Second}))
		sink := NewTelemetrySink(b, store, "flux.telemetry.>", dir, time.Hour, nil).KeepPlace("mixer.t")
		require.NoError(t, sink.Start(t.Context()))
		return func() {
			require.NoError(t, sink.sub.Unsubscribe())
			b.Close()
		}
	}
	lines := func() map[string]int {
		logs, err := store.QueryLogsFiltered(t.Context(), duckdb.LogQuery{Since: time.Now().Add(-time.Hour), Limit: 1000})
		require.NoError(t, err)
		seen := map[string]int{}
		for _, l := range logs {
			seen[l.Body]++
		}
		return seen
	}

	publishLines(t, js, 1, 2)
	stop := start()
	publishLines(t, js, 3, 5)
	require.Eventually(t, func() bool { return len(lines()) == 3 }, 20*time.Second, 20*time.Millisecond)
	stop()

	publishLines(t, js, 6, 8)
	stop = start()
	defer stop()
	publishLines(t, js, 9, 9)
	require.Eventually(t, func() bool { return len(lines()) == 7 }, 20*time.Second, 20*time.Millisecond, "%v", lines())
	require.Equal(t, map[string]int{"line 3": 1, "line 4": 1, "line 5": 1, "line 6": 1, "line 7": 1, "line 8": 1, "line 9": 1}, lines())
}
