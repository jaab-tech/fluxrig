// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package telemetry

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// spanQueueSize is how many ended spans wait for the bus. The library drops
// the next ones without a word, which is what unsentSpans is for.
const spanQueueSize = 2048

// telemetryQuietFor is how long the warnings about telemetry that does not get
// out stay quiet after one.
const telemetryQuietFor = time.Minute

// traceSampler decides which traces are recorded. The decision is made where
// the trace starts and travels with the message, so the Racks after it follow
// it and no trace is recorded in part. It depends on the trace ID only: which
// message it is, or how it ends, does not change it.
func traceSampler(ratio *float64) sdktrace.Sampler {
	if ratio == nil || *ratio >= 1 {
		return sdktrace.ParentBased(sdktrace.AlwaysSample())
	}
	return sdktrace.ParentBased(sdktrace.TraceIDRatioBased(*ratio))
}

// unsentSpans counts the spans that did not get to the bus: the ones the bus
// refused, and the ones the queue had no room for. The queue does not report
// those, so they are what ended and was not handed to the exporter, less what
// can still be waiting. An export that timed out is not counted: the client
// may hold it and send it when it is connected again. So the count is a
// minimum.
type unsentSpans struct {
	waiting int64 // the most spans the library holds: its queue and a batch

	ended  atomic.Int64
	handed atomic.Int64
	failed atomic.Int64

	mu       sync.Mutex
	dropped  int64 // for want of room in the queue
	counted  int64
	unsaid   int64
	lastWarn time.Time
}

func (u *unsentSpans) OnStart(context.Context, sdktrace.ReadWriteSpan) {}

func (u *unsentSpans) OnEnd(s sdktrace.ReadOnlySpan) {
	if s.SpanContext().IsSampled() {
		u.ended.Add(1)
	}
}

func (u *unsentSpans) Shutdown(context.Context) error   { return nil }
func (u *unsentSpans) ForceFlush(context.Context) error { return nil }

// watch returns next with its exports counted.
func (u *unsentSpans) watch(next sdktrace.SpanExporter) sdktrace.SpanExporter {
	return &watchedExporter{SpanExporter: next, unsent: u}
}

type watchedExporter struct {
	sdktrace.SpanExporter
	unsent *unsentSpans
}

func (w *watchedExporter) ExportSpans(ctx context.Context, spans []sdktrace.ReadOnlySpan) error {
	err := w.SpanExporter.ExportSpans(ctx, spans)
	w.unsent.exported(len(spans), err, time.Now())
	return err
}

func (u *unsentSpans) exported(n int, err error, now time.Time) {
	// handed before ended: a span that ends in between counts as waiting.
	handed := u.handed.Add(int64(n))
	if err != nil && !errors.Is(err, context.DeadlineExceeded) {
		u.failed.Add(int64(n))
	}
	over := u.ended.Load() - handed - u.waiting

	u.mu.Lock()
	defer u.mu.Unlock()
	// Once the queue empties, less is waiting and over falls, but what was
	// dropped stays dropped: the highest value holds.
	u.dropped = max(u.dropped, over)
	total := u.failed.Load() + u.dropped
	if total > u.counted {
		if m := GetMetrics(); m != nil && m.SpansUnsent != nil {
			m.SpansUnsent.Add(context.Background(), total-u.counted)
		}
		u.unsaid += total - u.counted
		u.counted = total
	}
	if u.unsaid > 0 && now.Sub(u.lastWarn) >= telemetryQuietFor {
		slog.Warn("Telemetry: spans did not get to the bus, so some traces are incomplete or missing. Messages and their counts are not affected",
			"at_least", u.unsaid, "since_start", u.counted)
		u.unsaid, u.lastWarn = 0, now
	}
}

// exportErrorLog receives the errors of the OpenTelemetry library, which
// repeat with every export while the bus is away. Without it the library
// prints the bare error ("context deadline exceeded"), which does not say what
// failed. It logs one a minute, with how many it did not log.
type exportErrorLog struct {
	mu      sync.Mutex
	last    time.Time
	skipped int
}

func (l *exportErrorLog) Handle(err error) {
	l.mu.Lock()
	if !l.last.IsZero() && time.Since(l.last) < telemetryQuietFor {
		l.skipped++
		l.mu.Unlock()
		slog.Debug("Telemetry: OpenTelemetry reported an error", "error", err)
		return
	}
	skipped := l.skipped
	l.last, l.skipped = time.Now(), 0
	l.mu.Unlock()
	slog.Info("Telemetry: OpenTelemetry reported an error, an export may be incomplete", "error", err, "similar_not_logged", skipped)
}
