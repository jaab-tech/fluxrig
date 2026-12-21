// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package ingest_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/jaab-tech/fluxrig/pkg/bus"
	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/ingest"
	"github.com/jaab-tech/fluxrig/pkg/telemetry"
)

// A metrics batch reaches the cache as one update: every entity of the batch
// carries the same timestamp.
func TestCacheSink_BatchSharesOneUpdate(t *testing.T) {
	mockBus := bus.NewMockBus()
	cache := telemetry.NewMetricsCache()
	sink := ingest.NewCacheSink(mockBus, "flux.telemetry.>", cache)
	if err := sink.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = sink.Stop() }()

	wire, gear := uuid.New(), uuid.New()
	msg := fluxmsg.New()
	msg.Metadata["type"] = "telemetry.batch.metrics"
	msg.Data = map[string]any{"batch": []any{
		map[string]any{"entity_id": wire.String(), "entity_name": "a.out->b.in", "name": "flux.wire.messages_received", "value": uint64(7)},
		map[string]any{"entity_id": gear.String(), "entity_name": "b", "name": "flux.gear.messages_in", "value": uint64(7)},
		map[string]any{"entity_id": gear.String(), "entity_name": "b", "name": "flux.gear.errors", "value": uint64(1)},
	}}
	if err := mockBus.Publish(context.Background(), "flux.telemetry.rack-a.metrics", msg); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	var w, g *telemetry.EntityStats
	for time.Now().Before(deadline) {
		w, g = cache.GetStats(wire), cache.GetStats(gear)
		if w != nil && g != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if w == nil || g == nil {
		t.Fatalf("batch not in the cache: wire=%v gear=%v", w, g)
	}
	if got := w.Metrics["flux.wire.messages_received"].Value; got != 7 {
		t.Errorf("wire messages = %v, want 7", got)
	}
	if got := g.Metrics["flux.gear.errors"].Value; got != 1 {
		t.Errorf("gear errors = %v, want 1", got)
	}
	if !w.LastUpdate.Equal(g.LastUpdate) {
		t.Errorf("one batch, two update times: wire %v, gear %v", w.LastUpdate, g.LastUpdate)
	}
}
