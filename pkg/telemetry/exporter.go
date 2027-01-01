// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package telemetry

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/trace"

	"github.com/jaab-tech/fluxrig/pkg/bus"
	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/idgen"
)

// NatsWriter implements the io.Writer interface for JSON logs,
// but also provides methods for Spans and Metrics.
type NatsWriter struct {
	bus         bus.Bus
	entityID    uuid.UUID
	entityName  string
	baseSubject string
	gen         *idgen.IDGenerator
	timeout     time.Duration
}

func NewNatsWriter(b bus.Bus, entityID uuid.UUID, entityName, baseSubject string, gen *idgen.IDGenerator, timeout time.Duration) *NatsWriter {
	if timeout == 0 {
		timeout = 500 * time.Millisecond
	}
	return &NatsWriter{
		bus:         b,
		entityID:    entityID,
		entityName:  entityName,
		baseSubject: baseSubject,
		gen:         gen,
		timeout:     timeout,
	}
}

// Write implements io.Writer for Logs (OTel Logs Exporter writes JSON bytes here)
func (w *NatsWriter) Write(p []byte) (n int, err error) {
	// OTel JSON Log Record -> Wrap in FluxMsg
	// Inject common metadata (machine_id, machine_name)
	// Since input is bytes, wrap in structure if needed
	// or assume the bytes are the 'body'.
	//
	// However, the OTel JSON exporter produces a complete JSON object.
	// We'll wrap that in map to add extra context or just send it as data.
	// Let's add context at Ingest time or Client time?
	// Client time is better.
	//
	// Alternative: Unmarshal to map, append fields, and Marshal, or use a structured transport wrapper.
	// Performance penalty, but safer.
	var record map[string]interface{}
	if errJSON := json.Unmarshal(p, &record); errJSON != nil {
		return 0, errJSON
	}
	record["entity_id"] = w.entityID
	record["entity_name"] = w.entityName

	msg := fluxmsg.New()
	msg.FluxID, _ = w.gen.NextFluxID()
	msg.Data = map[string]any{"record": record}
	msg.Metadata["type"] = "telemetry.log.json"
	msg.Metadata["scope"] = "telemetry"

	entityName := w.entityName
	if entityName == "" {
		entityName = "unknown"
	}

	// Bound the publish. An unbounded context.Background() here lets a
	// JetStream publish to a replicated stream block forever when the stream
	// has no quorum (a fresh cluster still forming, or a node cut off from its
	// peers). During the startup log flush this stalls the Mixer before it
	// ever binds its API, which the phase-6 testbed caught. the writer's
	// timeout is the bound.
	wctx, cancel := context.WithTimeout(context.Background(), w.timeout)
	defer cancel()
	if err := w.bus.Publish(wctx, w.baseSubject+"."+entityName+".logs.json", msg); err != nil {
		return 0, err
	}
	return len(p), nil
}

// ------ Trace Exporter ------

type SpanExporter struct {
	*NatsWriter
}

func NewSpanExporter(w *NatsWriter) *SpanExporter {
	return &SpanExporter{w}
}

func (e *SpanExporter) ExportSpans(ctx context.Context, spans []trace.ReadOnlySpan) error {
	batchedPayload := make([]map[string]interface{}, 0, len(spans))
	for _, span := range spans {
		s := map[string]interface{}{
			"type":           "span",
			"trace_id":       span.SpanContext().TraceID().String(),
			"span_id":        span.SpanContext().SpanID().String(),
			"parent_span_id": "",
			"name":           span.Name(),
			"start_time":     span.StartTime().UnixMicro(),
			"end_time":       span.EndTime().UnixMicro(),
			"status":         span.Status().Code.String(),
			"kind":           span.SpanKind().String(),
			"entity_id":      e.entityID,
			"entity_name":    e.entityName,
		}
		if span.Parent().IsValid() {
			s["parent_span_id"] = span.Parent().SpanID().String()
		}
		s["attributes"] = attributeToMap(span.Attributes())
		batchedPayload = append(batchedPayload, s)
	}

	msg := fluxmsg.New()
	msg.FluxID, _ = e.gen.NextFluxID()
	msg.Data = map[string]any{"batch": batchedPayload}
	msg.Metadata["type"] = "telemetry.batch.spans"
	msg.Metadata["scope"] = "telemetry"

	// QoS: Strict timeout for telemetry
	exportCtx, cancel := context.WithTimeout(ctx, e.timeout)
	entityName := e.entityName
	if entityName == "" {
		entityName = "unknown"
	}
	err := e.bus.Publish(exportCtx, e.baseSubject+"."+entityName+".spans", msg)
	cancel()
	if err == nil {
		slog.Debug("Telemetry: Spans exported successfully", "count", len(spans), "subject", e.baseSubject+"."+entityName+".spans")
	}
	return err
}

func (e *SpanExporter) Shutdown(ctx context.Context) error { return nil }

// ------ Log Exporter ------

type LogExporter struct {
	*NatsWriter
}

func NewLogExporter(w *NatsWriter) *LogExporter {
	return &LogExporter{w}
}

func (e *LogExporter) Export(ctx context.Context, records []sdklog.Record) error {
	batchedPayload := make([]map[string]interface{}, 0, len(records))
	for _, rec := range records {
		r := map[string]interface{}{
			"type":        "log",
			"timestamp":   rec.Timestamp().UnixMicro(),
			"severity":    rec.Severity().String(),
			"body":        rec.Body().AsString(),
			"entity_id":   e.entityID,
			"entity_name": e.entityName,
		}
		if rec.TraceID().IsValid() {
			r["trace_id"] = rec.TraceID().String()
		}
		if rec.SpanID().IsValid() {
			r["span_id"] = rec.SpanID().String()
		}
		attrs := make(map[string]interface{})
		rec.WalkAttributes(func(kv attribute.KeyValue) bool {
			attrs[string(kv.Key)] = logValueToInterface(kv.Value)
			return true
		})
		r["attributes"] = attrs
		batchedPayload = append(batchedPayload, r)
	}

	msg := fluxmsg.New()
	msg.FluxID, _ = e.gen.NextFluxID()
	msg.Data = map[string]any{"batch": batchedPayload}
	msg.Metadata["type"] = "telemetry.batch.logs"
	msg.Metadata["scope"] = "telemetry"

	// QoS: Strict timeout for telemetry
	exportCtx, cancel := context.WithTimeout(ctx, e.timeout)
	entityName := e.entityName
	if entityName == "" {
		entityName = "unknown"
	}
	err := e.bus.Publish(exportCtx, e.baseSubject+"."+entityName+".logs", msg)
	cancel()
	return err
}

func (e *LogExporter) Shutdown(ctx context.Context) error   { return nil }
func (e *LogExporter) ForceFlush(ctx context.Context) error { return nil }

// ------ Metric Exporter ------

// MetricExporter publishes each export as telemetry.batch.metrics messages:
// one message per maxBatch points, so the Mixer applies the points of one
// export together and a reader never sees half of it. A Rack that reports
// more points than maxBatch is split, which keeps each message under the bus
// message size limit.
//
// A counter's point is what was counted since the export before it, so a
// message that is not sent would take its counts with it. It is kept and sent
// again, before the newer ones, with the next export. The bus gives a message
// the same deduplication ID each time, so one that did arrive and whose
// confirmation was lost is not counted twice.
type MetricExporter struct {
	*NatsWriter
	maxBatch int

	mu      sync.Mutex
	pending []metricMessage // not confirmed yet, oldest first
}

// metricMessage is one message of an export and how many points it holds.
type metricMessage struct {
	msg    *fluxmsg.FluxMsg
	points int
}

// maxPendingPoints bounds what an exporter keeps while the bus does not
// answer. A Rack that reports 50 points every 5 seconds fills it in about half
// an hour. Past it the oldest messages are dropped, and a warning says so.
const maxPendingPoints = 20000

// NewMetricExporter returns an exporter that writes through w. maxBatch is
// the most points one message holds (telemetry.max_batch_size). A value of
// zero or less uses DefaultMaxBatchSize.
func NewMetricExporter(w *NatsWriter, maxBatch int) *MetricExporter {
	if maxBatch <= 0 {
		maxBatch = DefaultMaxBatchSize
	}
	return &MetricExporter{NatsWriter: w, maxBatch: maxBatch}
}

func (e *MetricExporter) Export(ctx context.Context, metrics *metricdata.ResourceMetrics) error {
	slog.Debug("MetricExporter: Export called", "scope_metrics_count", len(metrics.ScopeMetrics))
	idAttrs := make(map[string]interface{})
	for _, kv := range metrics.Resource.Attributes() {
		k := string(kv.Key)
		if isAllowedMetricAttribute(k) {
			idAttrs[k] = kv.Value.AsInterface()
		}
	}

	var batch []any
	for _, scopeMetrics := range metrics.ScopeMetrics {
		for _, m := range scopeMetrics.Metrics {
			for _, p := range resolvePoints(m) {
				// 1. Merge resource attributes as defaults (don't overwrite data point attributes)
				for k, v := range idAttrs {
					if _, exists := p.Attributes[k]; !exists {
						p.Attributes[k] = v
					}
				}

				// 2. Resolve Dynamic Identity (from attributes)
				finalID := e.entityID
				if idVal, ok := p.Attributes["flux.id"].(string); ok {
					if uid, err := uuid.Parse(idVal); err == nil {
						finalID = uid
					}
				}

				finalName := e.entityName
				if nameVal, ok := p.Attributes["flux.name"].(string); ok {
					finalName = nameVal
				}

				batch = append(batch, map[string]interface{}{
					"timestamp":   p.LinkTime.UnixMicro(),
					"attributes":  p.Attributes,
					"entity_id":   finalID,
					"entity_name": finalName,
					"name":        m.Name + p.Suffix,
					"type":        string(p.Type),
					"unit":        m.Unit,
					"value":       p.Value,
				})
			}
		}
	}

	entityName := e.entityName
	if entityName == "" {
		entityName = "unknown"
	}
	subject := e.baseSubject + "." + entityName + ".metrics"
	e.mu.Lock()
	defer e.mu.Unlock()
	for start := 0; start < len(batch); start += e.maxBatch {
		end := min(start+e.maxBatch, len(batch))
		msg := fluxmsg.New()
		msg.FluxID, _ = e.gen.NextFluxID()
		msg.Data = map[string]any{"batch": batch[start:end]}
		msg.Metadata["type"] = "telemetry.batch.metrics"
		msg.Metadata["scope"] = "telemetry"
		e.pending = append(e.pending, metricMessage{msg: msg, points: end - start})
	}
	return e.sendPending(ctx, subject)
}

// sendPending publishes the pending messages in order. It stops at the first
// one the bus does not confirm, so an export waits for one timeout and not for
// one per message, and keeps that one and the rest for the next export. A
// message the bus refuses for what it is would fail every time: it is dropped.
func (e *MetricExporter) sendPending(ctx context.Context, subject string) error {
	var errs []error
	for len(e.pending) > 0 {
		// QoS: Strict timeout for telemetry
		exportCtx, cancel := context.WithTimeout(ctx, e.timeout)
		err := e.bus.Publish(exportCtx, subject, e.pending[0].msg)
		cancel()
		if err != nil {
			errs = append(errs, err)
			if !errors.Is(err, bus.ErrInvalidMessage) {
				break
			}
		}
		e.pending[0] = metricMessage{}
		e.pending = e.pending[1:]
	}

	kept, dropped := 0, 0
	for _, m := range e.pending {
		kept += m.points
	}
	for kept > maxPendingPoints {
		kept -= e.pending[0].points
		dropped += e.pending[0].points
		e.pending[0] = metricMessage{}
		e.pending = e.pending[1:]
	}
	if dropped > 0 {
		slog.Warn("Telemetry: the bus does not take metrics, the oldest points are dropped", "dropped", dropped, "kept", kept)
	}
	return errors.Join(errs...)
}

func (e *MetricExporter) Temporality(k sdkmetric.InstrumentKind) metricdata.Temporality {
	switch k {
	case sdkmetric.InstrumentKindCounter,
		sdkmetric.InstrumentKindHistogram,
		sdkmetric.InstrumentKindObservableCounter:
		// These should be aggregated as deltas to simplify DuckDB logic
		return metricdata.DeltaTemporality
	case sdkmetric.InstrumentKindGauge,
		sdkmetric.InstrumentKindObservableGauge,
		sdkmetric.InstrumentKindUpDownCounter,
		sdkmetric.InstrumentKindObservableUpDownCounter:
		// These represent absolute point-in-time values or balances.
		// Delta here would represent a "change in balance" which is confusing for our charts.
		return metricdata.CumulativeTemporality
	default:
		return metricdata.DeltaTemporality
	}
}

// Point helper structure
type simplePoint struct {
	Type       MetricType
	Value      float64
	LinkTime   time.Time
	Attributes map[string]interface{}
	Suffix     string
}

// sumType is the type of a sum's points: a counter when a point is what was
// counted since the one before it (see Temporality), so a reader adds the
// points up. A balance that goes up and down is exported as its current
// value, which reads as a gauge.
func sumType(t metricdata.Temporality, monotonic bool) MetricType {
	if monotonic && t == metricdata.DeltaTemporality {
		return MetricTypeCounter
	}
	return MetricTypeGauge
}

func resolvePoints(m metricdata.Metrics) []simplePoint {
	var points []simplePoint

	switch data := m.Data.(type) {
	case metricdata.Gauge[int64]:
		for _, p := range data.DataPoints {
			points = append(points, simplePoint{
				Type:       MetricTypeGauge,
				Value:      float64(p.Value),
				LinkTime:   p.Time,
				Attributes: metricAttributeToMap(p.Attributes.ToSlice()),
			})
		}
	case metricdata.Gauge[float64]:
		for _, p := range data.DataPoints {
			points = append(points, simplePoint{
				Type:       MetricTypeGauge,
				Value:      p.Value,
				LinkTime:   p.Time,
				Attributes: metricAttributeToMap(p.Attributes.ToSlice()),
			})
		}
	case metricdata.Sum[int64]:
		for _, p := range data.DataPoints {
			points = append(points, simplePoint{
				Type:       sumType(data.Temporality, data.IsMonotonic),
				Value:      float64(p.Value),
				LinkTime:   p.Time,
				Attributes: metricAttributeToMap(p.Attributes.ToSlice()),
			})
		}
	case metricdata.Sum[float64]:
		for _, p := range data.DataPoints {
			points = append(points, simplePoint{
				Type:       sumType(data.Temporality, data.IsMonotonic),
				Value:      p.Value,
				LinkTime:   p.Time,
				Attributes: metricAttributeToMap(p.Attributes.ToSlice()),
			})
		}
	case metricdata.Histogram[float64]:
		for _, p := range data.DataPoints {
			attrs := metricAttributeToMap(p.Attributes.ToSlice())
			// Export Sum
			points = append(points, simplePoint{
				Type:       MetricTypeCounter,
				Value:      p.Sum,
				LinkTime:   p.Time,
				Attributes: attrs,
				Suffix:     ".sum",
			})
			// Export Count
			points = append(points, simplePoint{
				Type:       MetricTypeCounter,
				Value:      float64(p.Count),
				LinkTime:   p.Time,
				Attributes: attrs,
				Suffix:     ".count",
			})
		}
	}
	return points
}

// attributeToMap converts OTel attributes to map
func attributeToMap(attrs []attribute.KeyValue) map[string]interface{} {
	m := make(map[string]interface{}, len(attrs))
	for _, kv := range attrs {
		m[string(kv.Key)] = kv.Value.AsInterface()
	}
	return m
}

// metricAttributeToMap filters attributes to prevent cardinality explosion
func metricAttributeToMap(attrs []attribute.KeyValue) map[string]interface{} {
	m := make(map[string]interface{})
	for _, kv := range attrs {
		k := string(kv.Key)
		if isAllowedMetricAttribute(k) {
			m[k] = kv.Value.AsInterface()
		}
	}
	return m
}

func isAllowedMetricAttribute(k string) bool {
	switch k {
	case "component", "subject", "error", "status", "gear_id", "port_id", "outcome", "handler":
		return true
	case "state", "cpu", "device", "disk", "usage", "direction", "process", "filesystem":
		return true
	}
	return strings.HasPrefix(k, "flux.")
}

func (e *MetricExporter) Aggregation(k sdkmetric.InstrumentKind) sdkmetric.Aggregation {
	return sdkmetric.DefaultAggregationSelector(k)
}

func (e *MetricExporter) Shutdown(ctx context.Context) error   { return nil }
func (e *MetricExporter) ForceFlush(ctx context.Context) error { return nil }

// logValueToInterface converts an OTel attribute value into the plain Go value
// that goes onto the bus.
//
// The log signal used to carry its own value type; since otel/log v0.21.0 it
// shares attribute.Value with traces and metrics, and that type already knows
// how to unwrap itself. The switch this replaces mapped each kind by hand and
// flattened slices and maps to their string form, which lost their contents.
func logValueToInterface(v attribute.Value) interface{} {
	return v.AsInterface()
}
