// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package ingest

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/bus"
	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
)

// storeSpanMsg stores the spans of msg at once, as a sink without deferred
// deliveries does.
func storeSpanMsg(s *TelemetrySink, msg *fluxmsg.FluxMsg) error {
	rows, err := spanRows(msg)
	if err != nil {
		return err
	}
	return s.storeSpans(rows)
}

func spanNames(t *testing.T, s *TelemetrySink) []string {
	t.Helper()
	rows, err := s.store.DB().Query("SELECT name FROM telemetry_spans ORDER BY name")
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	var names []string
	for rows.Next() {
		var n string
		require.NoError(t, rows.Scan(&n))
		names = append(names, n)
	}
	require.NoError(t, rows.Err())
	return names
}

func named(names ...string) *fluxmsg.FluxMsg {
	items := make([]any, 0, len(names))
	for _, n := range names {
		items = append(items, map[any]any{"name": n})
	}
	return batchOf(TypeBatchSpans, items...)
}

// deliver hands msg to the sink as the bus does, and returns where its
// outcome arrives.
func deliver(s *TelemetrySink, msg *fluxmsg.FluxMsg) chan error {
	settled := make(chan error, 1)
	bus.RunDeferrable(context.Background(), func(ctx context.Context) error { return s.handleMessage(ctx, msg) },
		func(err error) { settled <- err })
	return settled
}

// A telemetry message is acknowledged once its spans are stored, not before.
func TestSpans_AreAcknowledgedAfterTheyAreStored(t *testing.T) {
	sink := &TelemetrySink{store: newIsolationTestStore(t)}
	first, second := deliver(sink, named("a", "b")), deliver(sink, named("c"))
	require.Empty(t, first)
	require.Empty(t, spanNames(t, sink))
	for _, ch := range []chan error{first, second} {
		select {
		case err := <-ch:
			require.NoError(t, err)
		case <-time.After(20 * spanGroupWait):
			t.Fatal("not acknowledged")
		}
	}
	require.Equal(t, []string{"a", "b", "c"}, spanNames(t, sink))
}

// A full group does not wait for the timer, and closing stores what is left
// and takes no more.
func TestSpans_AFullGroupAndTheLastOneAreStoredAtOnce(t *testing.T) {
	sink := &TelemetrySink{store: newIsolationTestStore(t)}
	many := make([]string, spanGroupRows)
	full := deliver(sink, named(many...))
	require.Len(t, full, 1)
	require.NoError(t, <-full)

	last := deliver(sink, named("last"))
	sink.closeSpans()
	require.Len(t, last, 1)
	require.NoError(t, <-last)
	late := deliver(sink, named("late"))
	sink.closeSpans()
	require.Empty(t, late, "a message that was not stored must not be acknowledged")
	require.Len(t, spanNames(t, sink), spanGroupRows+1)
}

// A refused row costs only itself, also for the other messages of the group,
// and its message does not come again, which would store its good rows twice. A
// message with nothing stored does come again.
func TestSpans_ARefusedRowOfAGroup(t *testing.T) {
	sink := &TelemetrySink{store: newIsolationTestStore(t)}
	good, mixed, bad := deliver(sink, named("a")), deliver(sink, named("b", notUTF8, "c")), deliver(sink, named(notUTF8))
	sink.closeSpans()
	require.NoError(t, <-good)
	require.NoError(t, <-mixed)
	require.ErrorContains(t, <-bad, "1 of 1")
	require.Equal(t, []string{"a", "b", "c"}, spanNames(t, sink))
}
