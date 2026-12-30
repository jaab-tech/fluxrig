// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package conductor

import (
	"context"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Outcomes of a request on "in". One counter carries them all, so a dashboard
// reads the share of each against the total.
const (
	outcomeRouted        = "routed"
	outcomeEmitFailed    = "emit_failed"
	outcomeAttached      = "attached"
	outcomeReplayed      = "replayed"
	outcomeOverloaded    = reasonOverloaded
	outcomeNoRoute       = reasonNoRoute
	outcomeNoDestination = reasonNoDestination
	outcomeNoKey         = reasonNoKey
	outcomeInvalidOrigin = reasonInvalidOrigin
)

// Outcomes of a reply on "in_reply".
const (
	outcomeMatched         = "matched"
	outcomeUnmatched       = "unmatched"
	outcomeAlreadyRedeemed = "already_redeemed"
)

// metrics are the Conductor's counters and its round-trip histogram. They are
// registered on the global meter provider, as the io gears do, and carry only
// bounded attributes: the gear's name, the outcome and the destination port.
// Never a correlation key or a field value.
//
// A nil *metrics records nothing, so a gear built without Init stays usable.
type metrics struct {
	gear     attribute.KeyValue
	requests metric.Int64Counter
	replies  metric.Int64Counter
	expired  metric.Int64Counter
	latency  metric.Float64Histogram
}

func newMetrics(gearName string) *metrics {
	meter := otel.GetMeterProvider().Meter("fluxrig/gears/conductor")
	m := &metrics{gear: attribute.String("gear", gearName)}
	// A failed instrument creation returns a no-op instrument, so the gear
	// keeps switching without the metric rather than failing to start.
	m.requests, _ = meter.Int64Counter("flux.conductor.requests",
		metric.WithDescription("Requests that arrived on in, by outcome"))
	m.replies, _ = meter.Int64Counter("flux.conductor.replies",
		metric.WithDescription("Replies that arrived on in_reply, by outcome"))
	m.expired, _ = meter.Int64Counter("flux.conductor.expired",
		metric.WithDescription("Tickets that timed out before their reply, by destination"))
	m.latency, _ = meter.Float64Histogram("flux.conductor.round_trip_ms",
		metric.WithDescription("Time from a request's ticket to its matched reply, by destination"),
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

func (m *metrics) expiry(ctx context.Context, destination string) {
	if m == nil {
		return
	}
	m.expired.Add(ctx, 1, metric.WithAttributes(m.gear, attribute.String("destination", destination)))
}

// roundTrip records the time from park to redeem. It uses the ticket's own
// timestamps, taken on the valet clock, so it measures what the Conductor saw:
// the request leaving toward its destination and the reply coming back.
func (m *metrics) roundTrip(ctx context.Context, destination string, parked, closed time.Time) {
	if m == nil || parked.IsZero() || closed.Before(parked) {
		return
	}
	ms := float64(closed.Sub(parked)) / float64(time.Millisecond)
	m.latency.Record(ctx, ms, metric.WithAttributes(m.gear, attribute.String("destination", destination)))
}
