// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package telemetry

import (
	"fmt"

	"go.opentelemetry.io/otel/metric"
)

// Metrics holds the initialized OpenTelemetry instruments for flux.
type Metrics struct {
	// Wire Metrics
	HeartbeatsSent metric.Int64Counter

	SpansUnsent          metric.Int64Counter
	TapRecordsLost       metric.Int64Counter
	WireMessagesSent     metric.Int64Counter
	WireMessagesReceived metric.Int64Counter
	WireBytesIn          metric.Int64Counter
	WireBytesOut         metric.Int64Counter
	WireMessagesDuration metric.Float64Histogram
	// WireErrors counts the messages of a wire that its target gear failed to process.
	WireErrors metric.Int64Counter

	// Gear Metrics
	GearProcessingTime metric.Float64Histogram
	GearMessagesIn     metric.Int64Counter
	GearMessagesOut    metric.Int64Counter
	GearErrors         metric.Int64Counter

	// Port Metrics
	PortMessagesIn        metric.Int64Counter
	PortMessagesOut       metric.Int64Counter
	PortBytesIn           metric.Int64Counter
	PortBytesOut          metric.Int64Counter
	PortConnectionsActive metric.Int64UpDownCounter
	PortConnectionsTotal  metric.Int64Counter

	// NATS Channel Metrics (per subject/stream)
	NatsMessagesPublished metric.Int64Counter // attrs: subject
	NatsMessagesReceived  metric.Int64Counter // attrs: subject
	NatsBytesPublished    metric.Int64Counter // attrs: subject
	NatsBytesReceived     metric.Int64Counter // attrs: subject
	NatsPublishLatency    metric.Float64Histogram
	NatsPublishErrors     metric.Int64Counter // attrs: subject

	// Bus Metrics (aggregate)
	BusPublishCount  metric.Int64Counter
	BusPublishErrors metric.Int64Counter

	// Outbox Metrics (offline store-and-forward)
	OutboxParked  metric.Int64Counter
	OutboxDrained metric.Int64Counter
	OutboxDropped metric.Int64Counter
	OutboxDepth   metric.Int64UpDownCounter
}

// NewMetrics initializes all metrics using the provided meter.
func NewMetrics(meter metric.Meter) (*Metrics, error) {
	m := &Metrics{}
	var err error

	// 1. Rack Metrics
	if m.HeartbeatsSent, err = meter.Int64Counter("flux.rack.heartbeats_sent", metric.WithDescription("Number of heartbeats sent")); err != nil {
		return nil, fmt.Errorf("failed to create flux.rack.heartbeats_sent: %w", err)
	}

	if m.SpansUnsent, err = meter.Int64Counter("flux.telemetry.spans_unsent", metric.WithDescription("Spans that did not get to the bus")); err != nil {
		return nil, fmt.Errorf("failed to create telemetry.spans_unsent: %w", err)
	}

	if m.TapRecordsLost, err = meter.Int64Counter("flux.tap.records_lost", metric.WithDescription("Tap records to store that did not get to the bus")); err != nil {
		return nil, fmt.Errorf("failed to create tap.records_lost: %w", err)
	}

	// 2. Wire Metrics
	if m.WireMessagesSent, err = meter.Int64Counter("flux.wire.messages_sent", metric.WithDescription("Total messages sent over wires")); err != nil {
		return nil, fmt.Errorf("failed to create wire.messages_sent: %w", err)
	}
	if m.WireMessagesReceived, err = meter.Int64Counter("flux.wire.messages_received", metric.WithDescription("Total messages received by wires")); err != nil {
		return nil, fmt.Errorf("failed to create wire.messages_received: %w", err)
	}
	if m.WireBytesIn, err = meter.Int64Counter("flux.wire.bytes_in", metric.WithDescription("Total bytes received by wires")); err != nil {
		return nil, fmt.Errorf("failed to create wire.bytes_in: %w", err)
	}
	if m.WireBytesOut, err = meter.Int64Counter("flux.wire.bytes_out", metric.WithDescription("Total bytes sent by wires")); err != nil {
		return nil, fmt.Errorf("failed to create wire.bytes_out: %w", err)
	}
	if m.WireMessagesDuration, err = meter.Float64Histogram("flux.wire.duration_ms", metric.WithDescription("Wire message processing latency in milliseconds"), metric.WithUnit("ms")); err != nil {
		return nil, fmt.Errorf("failed to create wire.duration_ms: %w", err)
	}
	if m.WireErrors, err = meter.Int64Counter("flux.wire.errors", metric.WithDescription("Messages of a wire its target gear failed to process")); err != nil {
		return nil, fmt.Errorf("failed to create wire.errors: %w", err)
	}

	// 2. Gear Metrics
	if m.GearProcessingTime, err = meter.Float64Histogram("flux.gear.processing_time_ms", metric.WithDescription("Gear processing latency in milliseconds"), metric.WithUnit("ms")); err != nil {
		return nil, fmt.Errorf("failed to create gear.processing_time_ms: %w", err)
	}
	if m.GearMessagesIn, err = meter.Int64Counter("flux.gear.messages_in", metric.WithDescription("Messages entering gears")); err != nil {
		return nil, fmt.Errorf("failed to create gear.messages_in: %w", err)
	}
	if m.GearMessagesOut, err = meter.Int64Counter("flux.gear.messages_out", metric.WithDescription("Messages leaving gears")); err != nil {
		return nil, fmt.Errorf("failed to create gear.messages_out: %w", err)
	}
	if m.GearErrors, err = meter.Int64Counter("flux.gear.errors", metric.WithDescription("Errors encountered by gears")); err != nil {
		return nil, fmt.Errorf("failed to create gear.errors: %w", err)
	}

	// 3. Port Metrics
	if m.PortMessagesIn, err = meter.Int64Counter("flux.port.messages_in", metric.WithDescription("Messages entering ports")); err != nil {
		return nil, fmt.Errorf("failed to create port.messages_in: %w", err)
	}
	if m.PortMessagesOut, err = meter.Int64Counter("flux.port.messages_out", metric.WithDescription("Messages leaving ports")); err != nil {
		return nil, fmt.Errorf("failed to create port.messages_out: %w", err)
	}
	if m.PortBytesIn, err = meter.Int64Counter("flux.port.bytes_in", metric.WithDescription("Bytes entering ports")); err != nil {
		return nil, fmt.Errorf("failed to create port.bytes_in: %w", err)
	}
	if m.PortBytesOut, err = meter.Int64Counter("flux.port.bytes_out", metric.WithDescription("Bytes leaving ports")); err != nil {
		return nil, fmt.Errorf("failed to create port.bytes_out: %w", err)
	}
	if m.PortConnectionsActive, err = meter.Int64UpDownCounter("flux.port.connections_active", metric.WithDescription("Current active connections on ports")); err != nil {
		return nil, fmt.Errorf("failed to create port.connections_active: %w", err)
	}
	if m.PortConnectionsTotal, err = meter.Int64Counter("flux.port.connections_total", metric.WithDescription("Total connections accepted by ports")); err != nil {
		return nil, fmt.Errorf("failed to create port.connections_total: %w", err)
	}

	// 4. NATS Channel Metrics
	if m.NatsMessagesPublished, err = meter.Int64Counter("flux.nats.messages_published", metric.WithDescription("Messages published to NATS subjects")); err != nil {
		return nil, fmt.Errorf("failed to create nats.messages_published: %w", err)
	}
	if m.NatsMessagesReceived, err = meter.Int64Counter("flux.nats.messages_received", metric.WithDescription("Messages received from NATS subjects")); err != nil {
		return nil, fmt.Errorf("failed to create nats.messages_received: %w", err)
	}
	if m.NatsBytesPublished, err = meter.Int64Counter("flux.nats.bytes_published", metric.WithDescription("Bytes published to NATS subjects")); err != nil {
		return nil, fmt.Errorf("failed to create nats.bytes_published: %w", err)
	}
	if m.NatsBytesReceived, err = meter.Int64Counter("flux.nats.bytes_received", metric.WithDescription("Bytes received from NATS subjects")); err != nil {
		return nil, fmt.Errorf("failed to create nats.bytes_received: %w", err)
	}
	if m.NatsPublishLatency, err = meter.Float64Histogram("flux.nats.publish_latency_ms", metric.WithDescription("NATS publish latency in milliseconds"), metric.WithUnit("ms")); err != nil {
		return nil, fmt.Errorf("failed to create nats.publish_latency_ms: %w", err)
	}
	if m.NatsPublishErrors, err = meter.Int64Counter("flux.nats.publish_errors", metric.WithDescription("NATS publish errors")); err != nil {
		return nil, fmt.Errorf("failed to create nats.publish_errors: %w", err)
	}

	// 5. Bus Metrics (Aggregate)
	if m.BusPublishCount, err = meter.Int64Counter("flux.bus.publish_count", metric.WithDescription("Total messages published to bus")); err != nil {
		return nil, fmt.Errorf("failed to create bus.publish_count: %w", err)
	}
	if m.BusPublishErrors, err = meter.Int64Counter("flux.bus.publish_errors", metric.WithDescription("Total bus publish errors")); err != nil {
		return nil, fmt.Errorf("failed to create bus.publish_errors: %w", err)
	}

	// 6. Outbox Metrics (offline store-and-forward)
	if m.OutboxParked, err = meter.Int64Counter("flux.outbox.parked", metric.WithDescription("Bus-bound emissions parked while the bus is down")); err != nil {
		return nil, fmt.Errorf("failed to create outbox.parked: %w", err)
	}
	if m.OutboxDrained, err = meter.Int64Counter("flux.outbox.drained", metric.WithDescription("Parked emissions forwarded after the bus returned")); err != nil {
		return nil, fmt.Errorf("failed to create outbox.drained: %w", err)
	}
	if m.OutboxDropped, err = meter.Int64Counter("flux.outbox.dropped", metric.WithDescription("Parked emissions dropped: outbox full, or failed every drain attempt")); err != nil {
		return nil, fmt.Errorf("failed to create outbox.dropped: %w", err)
	}
	if m.OutboxDepth, err = meter.Int64UpDownCounter("flux.outbox.depth", metric.WithDescription("Emissions currently parked in the outbox")); err != nil {
		return nil, fmt.Errorf("failed to create outbox.depth: %w", err)
	}

	return m, nil
}
