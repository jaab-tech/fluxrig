// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package conductor

import (
	"context"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// withReader installs a meter provider for the test and restores the previous
// one after it, so the gear's Init registers on a reader the test can collect.
func withReader(t *testing.T) *sdkmetric.ManualReader {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	prev := otel.GetMeterProvider()
	otel.SetMeterProvider(provider)
	t.Cleanup(func() {
		otel.SetMeterProvider(prev)
		_ = provider.Shutdown(context.Background())
	})
	return reader
}

func collect(t *testing.T, reader *sdkmetric.ManualReader) metricdata.ResourceMetrics {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect: %v", err)
	}
	return rm
}

// count sums the counter points of name whose attribute key has value.
func count(rm metricdata.ResourceMetrics, name, key, value string) int64 {
	var total int64
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != name {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				continue
			}
			for _, p := range sum.DataPoints {
				if v, ok := p.Attributes.Value(attribute.Key(key)); ok && v.AsString() == value {
					total += p.Value
				}
			}
		}
	}
	return total
}

func roundTrips(rm metricdata.ResourceMetrics) (n uint64, sumMs float64) {
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "flux.conductor.round_trip_ms" {
				continue
			}
			h, ok := m.Data.(metricdata.Histogram[float64])
			if !ok {
				continue
			}
			for _, p := range h.DataPoints {
				n += p.Count
				sumMs += p.Sum
			}
		}
	}
	return n, sumMs
}

// Every outcome of a request and of a reply is counted, a matched reply records
// its round trip on the valet clock, and a ticket that times out is counted by
// destination.
func TestMetricsCountOutcomesAndRecordTheRoundTrip(t *testing.T) {
	reader := withReader(t)
	clk := newFakeClock()
	g, em := newTestGear(t, clk, nil)
	ctx := context.Background()

	mustProcess := func(port string, stan string) {
		t.Helper()
		msg := request(stan)
		if port == "in_reply" {
			msg = reply(stan)
		}
		if err := g.ProcessPort(ctx, port, msg); err != nil {
			t.Fatalf("%s %s: %v", port, stan, err)
		}
	}

	mustProcess("in", "000001")
	clk.Advance(120 * time.Millisecond)
	mustProcess("in_reply", "000001") // matched after 120ms
	mustProcess("in_reply", "000777") // no ticket for it
	mustProcess("in", "000002")
	mustProcess("in", "000002")   // retransmission while in flight
	clk.Advance(31 * time.Second) // past the 30s ticket TTL
	_ = em.take()

	rm := collect(t, reader)
	checks := []struct {
		name, key, value string
		want             int64
	}{
		{"flux.conductor.requests", "outcome", outcomeRouted, 2},
		{"flux.conductor.requests", "outcome", outcomeAttached, 1},
		{"flux.conductor.replies", "outcome", outcomeMatched, 1},
		{"flux.conductor.replies", "outcome", outcomeUnmatched, 1},
		{"flux.conductor.expired", "gear", "conductor-test", 1},
	}
	for _, c := range checks {
		if got := count(rm, c.name, c.key, c.value); got != c.want {
			t.Errorf("%s{%s=%s} = %d, want %d", c.name, c.key, c.value, got, c.want)
		}
	}
	n, sumMs := roundTrips(rm)
	if n != 1 || sumMs != 120 {
		t.Errorf("round trips = %d totaling %.3fms, want 1 of 120ms", n, sumMs)
	}
}

// A gear that was never initialized has no metrics, and recording on it is a
// no-op rather than a panic.
func TestNilMetricsRecordNothing(t *testing.T) {
	var m *metrics
	m.request(context.Background(), outcomeRouted)
	m.reply(context.Background(), outcomeMatched)
	m.expiry(context.Background(), "out_x")
	m.roundTrip(context.Background(), "out_x", time.Now(), time.Now())
}
