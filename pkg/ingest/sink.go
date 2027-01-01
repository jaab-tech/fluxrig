// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/jaab-tech/fluxrig/pkg/bus"
	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/store/duckdb"
	"github.com/jaab-tech/fluxrig/pkg/telemetry"
)

const (
	TypeLog          = "telemetry.log"
	TypeLogJSON      = "telemetry.log.json"
	TypeBatchLogs    = "telemetry.batch.logs"
	TypeMetric       = "telemetry.metric"
	TypeBatchMetrics = "telemetry.batch.metrics"
	TypeSpan         = "telemetry.span"
	TypeBatchSpans   = "telemetry.batch.spans"
)

// The telemetry tables and the columns this sink fills, in the order of the
// values of a row.
const (
	tableLogs    = "telemetry_logs"
	tableMetrics = "telemetry_metrics"
	tableSpans   = "telemetry_spans"
)

var (
	logColumns    = []string{"timestamp", "entity_id", "entity_type", "entity_name", "trace_id", "span_id", "severity", "source_file", "source_line", "source_func", "body", "attributes"}
	metricColumns = []string{"timestamp", "entity_id", "entity_name", "name", "description", "unit", "type", "value", "attributes"}
	spanColumns   = []string{"trace_id", "span_id", "parent_span_id", "name", "start_time", "end_time", "entity_id", "entity_name", "kind", "status_code", "attributes"}
)

// TelemetrySink consumes telemetry batches from NATS and writes them to DuckDB.
type TelemetrySink struct {
	bus           bus.Bus
	store         *duckdb.Store
	sub           bus.Subscription
	subject       string
	dataDir       string
	stopCh        chan struct{}
	stopOnce      sync.Once
	flushInterval time.Duration
	cache         *telemetry.MetricsCache
	// cacheOnly keeps the live metrics of the cache and stores nothing: with
	// a shared telemetry store, every Mixer serves live stats, and only the
	// lease holder writes (SharedSink).
	cacheOnly bool
	// spans are the spans received and not stored yet.
	spans spanGroup
	// consumer names the durable consumer that keeps the sink's place in the
	// stream (KeepPlace). Empty starts at new messages.
	consumer string
}

// KeepPlace makes the sink read the stream through a durable consumer of
// mixer, so a sink that starts again goes on from the first message the
// previous one did not store. Without it, what reached the stream and was not
// stored before a stop is never stored. Each Mixer keeps a store of its own,
// so each one has its own consumer. Call it before Start.
func (s *TelemetrySink) KeepPlace(mixer string) *TelemetrySink {
	s.consumer = "fluxrig_telemetry_local_" + fluxmsg.SubjectToken(mixer)
	return s
}

// NewCacheSink returns a sink that only feeds the live metrics cache.
func NewCacheSink(b bus.Bus, subject string, cache *telemetry.MetricsCache) *TelemetrySink {
	return &TelemetrySink{bus: b, subject: subject, cache: cache, cacheOnly: true, stopCh: make(chan struct{})}
}

func NewTelemetrySink(b bus.Bus, s *duckdb.Store, subject, dataDir string, interval time.Duration, cache *telemetry.MetricsCache) *TelemetrySink {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	return &TelemetrySink{
		bus:           b,
		store:         s,
		subject:       subject,
		dataDir:       dataDir,
		flushInterval: interval,
		stopCh:        make(chan struct{}),
		cache:         cache,
	}
}

func (s *TelemetrySink) Start(ctx context.Context) error {
	// 1. Subscribe to all telemetry
	subscribe := s.bus.Subscribe
	if s.consumer != "" {
		subscribe = func(subject string, handler bus.Handler) (bus.Subscription, error) {
			return bus.SubscribeWire(s.bus, subject, s.consumer, time.Time{}, handler)
		}
	}
	sub, err := subscribe(s.subject, s.handleMessage)
	if err != nil {
		return err
	}
	s.sub = sub
	slog.Info("Telemetry Sink Started", "subject", s.subject, "stores", !s.cacheOnly)
	if s.cacheOnly {
		return nil
	}

	go s.compactLoop(ctx)

	// 2. Start Background Flusher
	go func() {
		// Wait a few seconds for system to stabilize before first flush
		time.Sleep(3 * time.Second)

		ticker := time.NewTicker(s.flushInterval)
		defer ticker.Stop()

		slog.Debug("Telemetry Flusher Started", "interval", s.flushInterval)

		for {
			select {
			case <-ctx.Done():
				slog.Debug("Telemetry Flusher Context Done")
				return
			case <-s.stopCh:
				slog.Debug("Telemetry Flusher Stopped via channel")
				return
			case <-ticker.C:
				slog.Debug("Telemetry Flusher Firing")
				if err := s.store.FlushTelemetry(context.Background(), s.dataDir); err != nil {
					slog.Error("Failed to flush telemetry to parquet", "error", err)
				} else {
					slog.Debug("Telemetry Flush Successful")
				}
				// Also flush archiver buffer if it has data
				if err := s.store.FlushArchiverBuffer(context.Background(), s.dataDir); err != nil {
					slog.Debug("Archiver buffer flush skipped or failed", "error", err)
				}
			}
		}
	}()

	return nil
}

// compactInterval is how often the local store merges the files of its closed
// hours into one file per hour.
const compactInterval = 5 * time.Minute

// compactLoop compacts the closed hours of the local store, first one minute
// after the start and then every compactInterval. Only the local sink runs
// it: a shared store's files are written by whichever Mixer holds the lease.
func (s *TelemetrySink) compactLoop(ctx context.Context) {
	wait := time.Minute
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.stopCh:
			return
		case <-time.After(wait):
		}
		wait = compactInterval
		start := time.Now()
		n, err := s.store.CompactTelemetry(ctx, start.UTC())
		if err != nil {
			slog.Warn("telemetry compaction stopped", "error", err, "hours", n)
			continue
		}
		if n > 0 {
			slog.Debug("telemetry compacted", "hours", n, "took", time.Since(start))
		}
	}
}

// Stop is idempotent: closing stopCh a second time would panic, and a Rack
// shutdown path plus a signal handler can both reach for it. It also gives
// buffered telemetry one last, bounded flush, so data written since the
// previous tick is not left for a flush that will never come.
func (s *TelemetrySink) Stop() error {
	var err error
	s.stopOnce.Do(func() {
		close(s.stopCh)
		if s.sub != nil {
			if errUnsub := s.sub.Unsubscribe(); errUnsub != nil {
				err = errUnsub
			}
		}
		if s.cacheOnly {
			return
		}
		s.closeSpans()

		flushCtx, cancel := context.WithTimeout(context.Background(), s.flushInterval)
		defer cancel()
		if errFlush := s.store.FlushTelemetry(flushCtx, s.dataDir); errFlush != nil {
			slog.Error("Failed to flush telemetry on stop", "error", errFlush)
			if err == nil {
				err = errFlush
			}
		}
		if errArchive := s.store.FlushArchiverBuffer(flushCtx, s.dataDir); errArchive != nil {
			slog.Debug("Archiver buffer flush skipped or failed on stop", "error", errArchive)
		}
	})
	return err
}

func (s *TelemetrySink) handleMessage(ctx context.Context, msg *fluxmsg.FluxMsg) error {
	msgType := msg.Metadata["type"]
	if s.cacheOnly && msgType != TypeMetric && msgType != TypeBatchMetrics {
		return nil
	}

	var err error
	switch msgType {
	case TypeLog, TypeLogJSON, TypeBatchLogs:
		err = s.persistLogs(msg)
	case TypeMetric, TypeBatchMetrics:
		err = s.persistMetrics(msg)
	case TypeSpan, TypeBatchSpans:
		err = s.handleSpans(ctx, msg)
	default:
		slog.Debug("Unknown telemetry type", "type", msgType)
	}

	if err != nil {
		slog.Error("Failed to persist telemetry", "error", err, "type", msgType)
	}
	return deliverAgain(err)
}

// insert stores rows together, and returns the indexes of the ones it could
// not store. One malformed row must not cost the others, a batch can hold
// records of many gears and Racks: a set that is refused is split in two until
// the row at fault is alone. name names a row for the log.
func (s *TelemetrySink) insert(table string, columns []string, rows [][]any, name func(i int) string) map[int]bool {
	failed := map[int]bool{}
	s.insertRange(table, columns, rows, 0, name, failed)
	return failed
}

func (s *TelemetrySink) insertRange(table string, columns []string, rows [][]any, first int, name func(i int) string, failed map[int]bool) {
	err := s.store.AppendRows(context.Background(), table, columns, rows)
	switch {
	case err == nil:
	case len(rows) == 1:
		slog.Error("Failed to insert telemetry", "error", err, "table", table, "name", name(first))
		failed[first] = true
	default:
		slog.Debug("Telemetry batch refused, storing it in two halves", "table", table, "rows", len(rows), "error", err)
		half := len(rows) / 2
		s.insertRange(table, columns, rows[:half], first, name, failed)
		s.insertRange(table, columns, rows[half:], first+half, name, failed)
	}
}

// persistErr says how many records of one telemetry message were not stored.
type persistErr struct {
	kind          string
	failed, total int
}

func (e *persistErr) Error() string {
	return fmt.Sprintf("failed to persist %d of %d %s record(s)", e.failed, e.total, e.kind)
}

func persistError(kind string, failed, total int) error {
	if failed == 0 {
		return nil
	}
	return &persistErr{kind: kind, failed: failed, total: total}
}

// retryWait is the first pause before a telemetry message comes back that was
// not stored: 1, 2, 4 and 8 seconds, so a store that fails briefly costs none.
const retryWait = time.Second

// deliverAgain returns the error that has the stream deliver a telemetry
// message again, or nil. When some of its records were stored, the store
// works and refused the others for what they are: a new delivery would store
// the good ones twice and refuse those again.
func deliverAgain(err error) error {
	var p *persistErr
	if errors.As(err, &p) && p.failed < p.total {
		return nil
	}
	return bus.RetryAfter(err, retryWait)
}

func (s *TelemetrySink) persistLogs(msg *fluxmsg.FluxMsg) error {
	logs, err := DecodeLogs(msg)
	if err != nil {
		return err
	}

	rows := make([][]any, 0, len(logs))
	for _, rec := range logs {
		attrJSON, _ := json.Marshal(rec.Attributes)
		rows = append(rows, []any{
			time.UnixMicro(rec.TimestampMicros).UTC(), rec.EntityID, rec.EntityType, rec.EntityName, rec.TraceID, rec.SpanID,
			rec.Severity, rec.SourceFile, rec.SourceLine, rec.SourceFunc, rec.Body, string(attrJSON),
		})
	}
	failed := s.insert(tableLogs, logColumns, rows, func(i int) string { return logs[i].EntityName })
	return persistError("log", len(failed), len(logs))
}

func (s *TelemetrySink) persistMetrics(msg *fluxmsg.FluxMsg) error {
	msgType := msg.Metadata["type"]
	var metrics []map[string]any

	if msgType == TypeMetric {
		metrics = []map[string]any{msg.Data}
	} else {
		batch, ok := msg.Data["batch"].([]any)
		if !ok {
			return fmt.Errorf("invalid batch format for metrics")
		}
		for _, item := range batch {
			if m, ok := item.(map[string]any); ok {
				metrics = append(metrics, m)
			} else if mIface, okIface := item.(map[interface{}]interface{}); okIface {
				mMap := make(map[string]any)
				for k, v := range mIface {
					if ks, okK := k.(string); okK {
						mMap[ks] = v
					}
				}
				metrics = append(metrics, mMap)
			}
		}
	}

	rows := make([][]any, 0, len(metrics))
	// The cache takes the whole message in one step, after the loop, so a
	// reader never sees part of a batch.
	updates := make([]telemetry.GaugeUpdate, 0, len(metrics))
	for _, metric := range metrics {
		metric = cleanMap(metric).(map[string]any)
		str := func(k string) string { v, _ := metric[k].(string); return v }
		parseUUID := func(k string) uuid.UUID {
			switch v := metric[k].(type) {
			case uuid.UUID:
				return v
			case string:
				id, _ := uuid.Parse(v)
				return id
			case []byte:
				id, _ := uuid.FromBytes(v)
				return id
			default:
				return uuid.Nil
			}
		}
		f64 := func(k string) float64 {
			// CBOR decodes positive integers as uint64, so OTel int64
			// counters arrive as uint64 after a bus hop. Missing the
			// unsigned cases persisted every counter as 0.
			switch v := metric[k].(type) {
			case float64:
				return v
			case float32:
				return float64(v)
			case int64:
				return float64(v)
			case int:
				return float64(v)
			case int32:
				return float64(v)
			case int16:
				return float64(v)
			case uint64:
				return float64(v)
			case uint:
				return float64(v)
			case uint32:
				return float64(v)
			default:
				return 0
			}
		}

		eID := parseUUID("entity_id")
		eName := str("entity_name")

		var ts int64
		switch v := metric["timestamp"].(type) {
		case time.Time:
			ts = v.UnixMicro()
		case uint64:
			// What a positive integer decodes to after a bus hop. Without
			// this case every metric took the time the Mixer stored it, and
			// a sink that fell behind showed as a gap and then a burst.
			ts = int64(min(v, math.MaxInt64))
		case int64:
			ts = v
		case float64:
			ts = int64(v)
		default:
			ts = time.Now().UnixMicro()
		}
		if ts > 1e17 { // Nanoseconds
			ts /= 1000
		}

		valFloat := f64("value")
		attrJSON, _ := json.Marshal(metric["attributes"]) // cleaned with metric

		if eID == uuid.Nil {
			// A metric with no entity to attribute it to cannot be stored;
			// without this log the drop was silent and indistinguishable
			// from a metric nobody sent.
			slog.Warn("Dropping metric: missing or invalid entity_id", "name", str("name"))
			continue
		}

		rows = append(rows, []any{time.UnixMicro(ts).UTC(), eID, eName, str("name"), str("description"), str("unit"), str("type"), valFloat, string(attrJSON)})
		updates = append(updates, telemetry.GaugeUpdate{EntityID: eID, EntityName: eName, Name: str("name"), Value: valFloat})
	}
	var failed map[int]bool
	if !s.cacheOnly {
		failed = s.insert(tableMetrics, metricColumns, rows, func(i int) string { return updates[i].Name })
	}
	if s.cache != nil {
		// A metric that was not stored does not show in the cache either.
		stored := updates
		if len(failed) > 0 {
			stored = make([]telemetry.GaugeUpdate, 0, len(updates))
			for i, u := range updates {
				if !failed[i] {
					stored = append(stored, u)
				}
			}
		}
		s.cache.SetGauges(stored)
	}
	return persistError("metric", len(failed), len(rows))
}

func extractIdentityAndSource(baseName string, log map[string]any) (eType, eName, sFile, sFunc string, sLine int) {
	eName = baseName
	eType = "UNKNOWN"

	// 1. Try top-level entity_type
	if val, ok := log["entity_type"].(string); ok && val != "" {
		eType = strings.ToUpper(val)
	}

	// A structured line carries the code location in its attributes. A flat
	// JSON line carries it as top-level keys.
	attrs, ok := log["attributes"].(map[string]any)
	if ok {
		// 2. Try attributes['entity_type'] or attributes['component']
		if eType == "UNKNOWN" {
			if val, ok := attrs["entity_type"].(string); ok && val != "" {
				eType = strings.ToUpper(val)
			} else if val, ok := attrs["component"].(string); ok && val != "" {
				eType = strings.ToUpper(val)
			}
		}
	} else {
		attrs = log
	}

	// The logger writes the current OpenTelemetry names (code.file.path).
	// The older names (code.filepath) are still read.
	sFile = firstString(attrs, "code.file.path", "code.filepath")
	sFunc = firstString(attrs, "code.function.name", "code.function")
	for _, k := range []string{"code.line.number", "code.lineno"} {
		if n := logUint(attrs[k]); n != 0 {
			//nolint:gosec // a source line number fits in int
			sLine = int(n)
			break
		}
	}
	return
}

// firstString returns the first non-empty string value among keys.
func firstString(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := m[k].(string); ok && v != "" {
			return v
		}
	}
	return ""
}
