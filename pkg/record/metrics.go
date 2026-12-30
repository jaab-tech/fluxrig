// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package record

import (
	"context"
	"fmt"
	"sync/atomic"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Metrics are the audit trail counters. They remain in memory on each Mixer
// and export through the existing Mixer meter when telemetry is enabled.
type Metrics struct {
	seals          atomic.Int64
	entries        atomic.Int64
	sealFailures   atomic.Int64
	sinkFailures   atomic.Int64
	sinkMismatch   atomic.Int64
	verifyFailures atomic.Int64
	queries        atomic.Int64
	queryEntries   atomic.Int64
	queryAttempts  atomic.Int64
	verifyAttempts atomic.Int64
	exportAttempts atomic.Int64
	exports        atomic.Int64
	rawFailures    atomic.Int64
	rejected       atomic.Int64
}

func (m *Metrics) Seal(entries int) {
	m.seals.Add(1)
	m.entries.Add(int64(entries))
}

func (m *Metrics) SealFailed() { m.sealFailures.Add(1) }
func (m *Metrics) SinkFailed() { m.sinkFailures.Add(1) }

// SinkMismatch counts a seal held back because the sink holds seals the
// trail does not.
func (m *Metrics) SinkMismatch() { m.sinkMismatch.Add(1) }
func (m *Metrics) VerifyFailed() { m.verifyFailures.Add(1) }
func (m *Metrics) Query(entries int) {
	m.queries.Add(1)
	m.queryEntries.Add(int64(entries))
}
func (m *Metrics) QueryAttempt()  { m.queryAttempts.Add(1) }
func (m *Metrics) VerifyAttempt() { m.verifyAttempts.Add(1) }
func (m *Metrics) ExportAttempt() { m.exportAttempts.Add(1) }
func (m *Metrics) Export()        { m.exports.Add(1) }
func (m *Metrics) RawFailed()     { m.rawFailures.Add(1) }

// Rejected counts raw records left out of a seal because they are not one JSON
// object (CCC.Logging.CN10).
func (m *Metrics) Rejected(n int) { m.rejected.Add(int64(n)) }

// Register adds the audit instruments to the Mixer meter. The caller invokes
// this beside the lease instruments on the existing telemetry provider.
func (m *Metrics) Register(meter metric.Meter) error {
	items := []struct {
		name, desc string
		value      *atomic.Int64
	}{
		{"flux.mixer.record.seals", "Sealed audit batches", &m.seals},
		{"flux.mixer.record.entries", "Audit records included in sealed batches", &m.entries},
		{"flux.mixer.record.seal_failures", "Audit seal attempts that failed", &m.sealFailures},
		{"flux.mixer.record.sink_failures", "Audit seal copies that the external sink refused", &m.sinkFailures},
		{"flux.mixer.record.sink_mismatches", "Seals held back because the sink holds seals the trail does not", &m.sinkMismatch},
		{"flux.mixer.record.verify_failures", "Audit chain verifications that failed", &m.verifyFailures},
		{"flux.mixer.record.queries", "Audit trail queries", &m.queries},
		{"flux.mixer.record.query_entries", "Audit records returned by queries", &m.queryEntries},
		{"flux.mixer.record.query_attempts", "Audit query requests", &m.queryAttempts},
		{"flux.mixer.record.verify_attempts", "Audit chain verification requests", &m.verifyAttempts},
		{"flux.mixer.record.export_attempts", "Manual audit export requests", &m.exportAttempts},
		{"flux.mixer.record.exports", "Manual audit exports", &m.exports},
		{"flux.mixer.record.raw_publish_failures", "Mixer-owned audit records that failed to publish", &m.rawFailures},
		{"flux.mixer.record.rejected_entries", "Raw audit records left out of a seal because they are not one JSON object", &m.rejected},
	}
	for _, item := range items {
		counter, err := meter.Int64ObservableCounter(item.name,
			metric.WithDescription(item.desc),
			metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
				o.Observe(item.value.Load(), metric.WithAttributes(attribute.String("component", "record")))
				return nil
			}))
		if err != nil {
			return fmt.Errorf("record: register metric %s: %w", item.name, err)
		}
		_ = counter
	}
	return nil
}
