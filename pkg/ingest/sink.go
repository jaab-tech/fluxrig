// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package ingest

import (
	"context"
	"encoding/json"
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

var (
	// SQL Queries
	queryInsertSpan = `
		INSERT INTO telemetry_spans (trace_id, span_id, parent_span_id, name, start_time, end_time, entity_id, entity_name, attributes)
		VALUES (?, ?, ?, ?, to_timestamp(?/1000000.0), to_timestamp(?/1000000.0), ?, ?, ?)
	`
	queryInsertLog = `
		INSERT INTO telemetry_logs (timestamp, entity_id, entity_type, entity_name, trace_id, span_id, severity, source_file, source_line, source_func, body, attributes)
		VALUES (to_timestamp(?/1000000.0), ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`
	queryInsertMetric = `
		INSERT INTO telemetry_metrics (timestamp, entity_id, entity_name, name, description, unit, type, value, attributes)
		VALUES (to_timestamp(?/1000000.0), ?, ?, ?, ?, ?, ?, ?, ?)
	`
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
	sub, err := s.bus.Subscribe(s.subject, s.handleMessage)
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
		err = s.persistSpans(msg)
	default:
		slog.Debug("Unknown telemetry type", "type", msgType)
	}

	if err != nil {
		slog.Error("Failed to persist telemetry", "error", err, "type", msgType)
	}
	return err
}

func (s *TelemetrySink) persistLogs(msg *fluxmsg.FluxMsg) error {
	logs, err := DecodeLogs(msg)
	if err != nil {
		return err
	}

	var failed int
	for _, rec := range logs {
		attrJSON, _ := json.Marshal(rec.Attributes)
		if _, errExec := s.store.DB().Exec(queryInsertLog,
			rec.TimestampMicros, rec.EntityID, rec.EntityType, rec.EntityName, rec.TraceID, rec.SpanID,
			rec.Severity, rec.SourceFile, rec.SourceLine, rec.SourceFunc, rec.Body, string(attrJSON)); errExec != nil {
			// One malformed row must not cost every other row in the same
			// batch; a batch can hold logs from many gears and racks.
			slog.Error("Failed to insert log", "error", errExec, "entity_name", rec.EntityName)
			failed++
			continue
		}
	}
	if failed > 0 {
		return fmt.Errorf("failed to persist %d of %d log record(s)", failed, len(logs))
	}
	return nil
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

	var failed int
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
		case int64:
			if v > 1e17 { // Nanoseconds
				ts = v / 1000
			} else {
				ts = v
			}
		case float64:
			if v > 1e17 { // Nanoseconds
				ts = int64(v / 1000)
			} else {
				ts = int64(v)
			}
		default:
			ts = time.Now().UnixMicro()
		}

		valFloat := f64("value")
		attrJSON, _ := json.Marshal(cleanMap(metric["attributes"]))

		if eID == uuid.Nil {
			// A metric with no entity to attribute it to cannot be stored;
			// without this log the drop was silent and indistinguishable
			// from a metric nobody sent.
			slog.Warn("Dropping metric: missing or invalid entity_id", "name", str("name"))
			continue
		}

		if !s.cacheOnly {
			if _, errExec := s.store.DB().Exec(queryInsertMetric, ts, eID, eName, str("name"), str("description"), str("unit"), str("type"), valFloat, string(attrJSON)); errExec != nil {
				slog.Error("Failed to insert metric", "error", errExec, "name", str("name"))
				failed++
				continue
			}
		}
		updates = append(updates, telemetry.GaugeUpdate{EntityID: eID, EntityName: eName, Name: str("name"), Value: valFloat})
	}
	if s.cache != nil {
		s.cache.SetGauges(updates)
	}
	if failed > 0 {
		return fmt.Errorf("failed to persist %d of %d metric record(s)", failed, len(metrics))
	}
	return nil
}

func (s *TelemetrySink) persistSpans(msg *fluxmsg.FluxMsg) error {
	msgType := msg.Metadata["type"]
	var spans []map[string]any

	if msgType == TypeSpan {
		spans = []map[string]any{msg.Data}
	} else {
		batch, ok := msg.Data["batch"].([]any)
		if !ok {
			return fmt.Errorf("invalid batch format for spans")
		}
		for _, item := range batch {
			if s, ok := item.(map[string]any); ok {
				spans = append(spans, s)
			} else if sIface, okIface := item.(map[interface{}]interface{}); okIface {
				sMap := make(map[string]any)
				for k, v := range sIface {
					if ks, okK := k.(string); okK {
						sMap[ks] = v
					}
				}
				spans = append(spans, sMap)
			}
		}
	}

	var failed int
	for _, span := range spans {
		span = cleanMap(span).(map[string]any)
		str := func(k string) string { v, _ := span[k].(string); return v }
		u64 := func(k string) uint64 {
			switch v := span[k].(type) {
			case uint64:
				return v
			case float64:
				return uint64(v)
			case int64:
				if v < 0 {
					return 0
				}
				return uint64(v)
			default:
				return 0
			}
		}
		parseUUID := func(k string) uuid.UUID {
			switch v := span[k].(type) {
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

		attrJSON, _ := json.Marshal(cleanMap(span["attributes"]))

		if str("parent_span_id") != "" {
			slog.Debug("Ingest: Persisting linked span", "trace_id", str("trace_id"), "span_id", str("span_id"), "parent_id", str("parent_span_id"))
		}
		startU64 := u64("start_time")
		endU64 := u64("end_time")

		var startTS, endTS int64
		if startU64 > math.MaxInt64 {
			startTS = math.MaxInt64
		} else {
			startTS = int64(startU64)
		}

		if endU64 > math.MaxInt64 {
			endTS = math.MaxInt64
		} else {
			endTS = int64(endU64)
		}
		if startTS > 1e17 {
			startTS /= 1000
		}
		if endTS > 1e17 {
			endTS /= 1000
		}

		if _, errExec := s.store.DB().Exec(queryInsertSpan,
			str("trace_id"), str("span_id"), str("parent_span_id"), str("name"),
			startTS, endTS,
			parseUUID("entity_id"), str("entity_name"), string(attrJSON)); errExec != nil {
			slog.Error("Failed to insert span", "error", errExec, "name", str("name"))
			failed++
			continue
		}
	}
	if failed > 0 {
		return fmt.Errorf("failed to persist %d of %d span record(s)", failed, len(spans))
	}
	return nil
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
