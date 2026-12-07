// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package observer

import (
	"context"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Outcomes of a request and of a reply.
const (
	outcomeTracked   = "tracked"
	outcomeDuplicate = "duplicate"
	outcomeUntracked = "untracked"
	outcomeNoKey     = "no_key"
	outcomeMatched   = "matched"
	outcomeUnmatched = "unmatched"
)

// metrics are the observer's counters and its round-trip histogram, on the
// global meter provider. Attributes are bounded: the gear's name and the
// outcome. Never a correlation key or a field value. A nil *metrics records
// nothing.
type metrics struct {
	gear     attribute.KeyValue
	requests metric.Int64Counter
	replies  metric.Int64Counter
	expired  metric.Int64Counter
	latency  metric.Float64Histogram
}

func newMetrics(gearName string) *metrics {
	meter := otel.GetMeterProvider().Meter("fluxrig/gears/observer")
	m := &metrics{gear: attribute.String("gear", gearName)}
	m.requests, _ = meter.Int64Counter("flux.observer.requests",
		metric.WithDescription("Requests the observer saw pass, by outcome"))
	m.replies, _ = meter.Int64Counter("flux.observer.replies",
		metric.WithDescription("Replies the observer saw pass, by outcome"))
	m.expired, _ = meter.Int64Counter("flux.observer.expired",
		metric.WithDescription("Requests whose reply did not pass within the TTL"))
	m.latency, _ = meter.Float64Histogram("flux.observer.round_trip_ms",
		metric.WithDescription("Time from a request passing to its reply passing"),
		metric.WithUnit("ms"))
	return m
}

func (m *metrics) request(ctx context.Context, outcome string) {
	if m == nil {
		return
	}
	m.requests.Add(ctx, 1, metric.WithAttributes(m.gear, attribute.String("outcome", outcome)))
}

func (m *metrics) reply(ctx context.Context, outcome string) {
	if m == nil {
		return
	}
	m.replies.Add(ctx, 1, metric.WithAttributes(m.gear, attribute.String("outcome", outcome)))
}

func (m *metrics) expiry(ctx context.Context) {
	if m == nil {
		return
	}
	m.expired.Add(ctx, 1, metric.WithAttributes(m.gear))
}

func (m *metrics) roundTrip(ctx context.Context, d time.Duration) {
	if m == nil {
		return
	}
	m.latency.Record(ctx, float64(d)/float64(time.Millisecond), metric.WithAttributes(m.gear))
}
