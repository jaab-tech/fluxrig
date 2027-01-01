// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package ingest

import (
	"fmt"
	"testing"
	"time"

	"github.com/fxamacker/cbor/v2"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/telemetry"
)

// notUTF8 is a text DuckDB refuses to store.
const notUTF8 = "bad \xff text"

func batchOf(msgType string, items ...any) *fluxmsg.FluxMsg {
	msg := fluxmsg.New()
	msg.Metadata["type"] = msgType
	msg.Data = map[string]any{"batch": items}
	return msg
}

// A row DuckDB refuses costs only itself: the rows before and after it in the
// same message are stored, once.
func TestPersist_OneRefusedRowDoesNotCostTheOthers(t *testing.T) {
	id := uuid.New()
	names := []string{"first", notUTF8, "third"}
	for _, tc := range []struct {
		table, column, msgType string
		item                   func(name string) map[string]any
		persist                func(*TelemetrySink, *fluxmsg.FluxMsg) error
	}{
		{tableLogs, "body", TypeBatchLogs, func(n string) map[string]any { return map[string]any{"body": n} }, (*TelemetrySink).persistLogs},
		{tableMetrics, "name", TypeBatchMetrics, func(n string) map[string]any {
			return map[string]any{"entity_id": id, "name": n, "value": 1.0}
		}, (*TelemetrySink).persistMetrics},
		{tableSpans, "name", TypeBatchSpans, func(n string) map[string]any { return map[string]any{"name": n} }, storeSpanMsg},
	} {
		t.Run(tc.table, func(t *testing.T) {
			store := newIsolationTestStore(t)
			sink := &TelemetrySink{store: store}
			items := make([]any, 0, len(names))
			for _, n := range names {
				items = append(items, tc.item(n))
			}
			require.ErrorContains(t, tc.persist(sink, batchOf(tc.msgType, items...)), "1 of 3")

			rows, err := store.DB().Query(fmt.Sprintf("SELECT %s FROM %s ORDER BY 1", tc.column, tc.table))
			require.NoError(t, err)
			defer func() { _ = rows.Close() }()
			var got []string
			for rows.Next() {
				var v string
				require.NoError(t, rows.Scan(&v))
				got = append(got, v)
			}
			require.NoError(t, rows.Err())
			require.Equal(t, []string{"first", "third"}, got)
		})
	}
}

// The gauges of a batch reach the cache, except the one that was not stored.
func TestPersistMetrics_CacheLeavesOutTheRefusedRow(t *testing.T) {
	cache := telemetry.NewMetricsCache()
	sink := &TelemetrySink{store: newIsolationTestStore(t), cache: cache}
	id := uuid.New()
	require.Error(t, sink.persistMetrics(batchOf(TypeBatchMetrics,
		map[string]any{"entity_id": id, "entity_name": "r1", "name": "kept", "value": 7.0},
		map[string]any{"entity_id": id, "entity_name": "r1", "name": notUTF8, "value": 8.0},
	)))
	stats := cache.GetStats(id)
	require.NotNil(t, stats)
	require.Len(t, stats.Metrics, 1)
	require.Equal(t, 7.0, stats.Metrics["kept"].Value)
}

// A stored span reads back with the values it was sent with: the appender
// binds by type, not through SQL casts.
func TestPersistSpans_StoresTheValuesSent(t *testing.T) {
	store := newIsolationTestStore(t)
	sink := &TelemetrySink{store: store}
	id := uuid.New()
	start := time.Date(2026, 12, 31, 13, 58, 1, 123456000, time.UTC)
	end := start.Add(1500 * time.Microsecond)
	require.NoError(t, storeSpanMsg(sink, batchOf(TypeBatchSpans, map[string]any{
		"trace_id": "t1", "span_id": "s1", "parent_span_id": "p1", "name": "gear_process x",
		"start_time": uint64(start.UnixNano()), "end_time": uint64(end.UnixNano()),
		"entity_id": id, "entity_name": "rack-1", "attributes": map[string]any{"k": "v"},
		"kind": "server", "status": "Error",
	})))
	var gotID, trace, span, parent, name, entity, kind, status, attrs string
	var gotStart, gotEnd time.Time
	require.NoError(t, store.DB().QueryRow(`SELECT CAST(entity_id AS TEXT), trace_id, span_id, parent_span_id, name, entity_name, kind, status_code, attributes, start_time, end_time FROM telemetry_spans`).
		Scan(&gotID, &trace, &span, &parent, &name, &entity, &kind, &status, &attrs, &gotStart, &gotEnd))
	require.Equal(t, []string{id.String(), "t1", "s1", "p1", "gear_process x", "rack-1", "server", "Error", `{"k":"v"}`},
		[]string{gotID, trace, span, parent, name, entity, kind, status, attrs})
	require.True(t, start.Equal(gotStart), gotStart)
	require.True(t, end.Equal(gotEnd), gotEnd)
}

// BenchmarkPersistSpans is the cost of one message of spans.
func BenchmarkPersistSpans(b *testing.B) {
	sink := &TelemetrySink{store: newIsolationTestStore(b)}
	items := make([]any, 100)
	for i := range items {
		items[i] = map[string]any{"trace_id": "t", "span_id": fmt.Sprint(i), "name": "gear_process x", "entity_id": uuid.New(), "attributes": map[string]any{"k": "v"}}
	}
	msg := batchOf(TypeBatchSpans, items...)
	for b.Loop() {
		if err := storeSpanMsg(sink, msg); err != nil {
			b.Fatal(err)
		}
	}
}

// A metric keeps the time it was measured, in the types it has after a bus
// hop: a positive integer decodes from CBOR as uint64.
func TestPersistMetrics_KeepsTheMeasuredTimeAfterTheBus(t *testing.T) {
	store := newIsolationTestStore(t)
	sink := &TelemetrySink{store: store}
	measured := time.Date(2026, 12, 30, 21, 33, 52, 132683000, time.UTC)
	wire, err := cbor.Marshal(map[string]any{"batch": []any{
		map[string]any{"entity_id": uuid.New().String(), "name": "micros", "value": 1.0, "timestamp": measured.UnixMicro()},
		map[string]any{"entity_id": uuid.New().String(), "name": "nanos", "value": 1.0, "timestamp": measured.UnixNano()},
	}})
	require.NoError(t, err)
	msg := batchOf(TypeBatchMetrics)
	msg.Data = nil
	require.NoError(t, cbor.Unmarshal(wire, &msg.Data))
	require.NoError(t, sink.persistMetrics(msg))
	for _, name := range []string{"micros", "nanos"} {
		var got time.Time
		require.NoError(t, store.DB().QueryRow("SELECT timestamp FROM telemetry_metrics WHERE name = ?", name).Scan(&got))
		require.True(t, measured.Equal(got), "%s: stored %s", name, got)
	}
}

// A metric without an entity is dropped, and does not count as stored: when
// the store refuses all the others, the message has to come again.
func TestPersistMetrics_NothingStoredIsDeliveredAgain(t *testing.T) {
	store := newIsolationTestStore(t)
	_, err := store.DB().Exec("DROP TABLE " + tableMetrics)
	require.NoError(t, err)
	err = (&TelemetrySink{store: store}).persistMetrics(batchOf(TypeBatchMetrics,
		map[string]any{"entity_id": uuid.Nil, "name": "no entity", "value": 1.0},
		map[string]any{"entity_id": uuid.New(), "name": "refused", "value": 2.0}))
	require.Error(t, deliverAgain(err))
}
