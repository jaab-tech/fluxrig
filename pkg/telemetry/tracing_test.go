// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package telemetry

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/jaab-tech/fluxrig/pkg/bus"
	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
)

func ptr(f float64) *float64 { return &f }

func recorded(ratio *float64, parent context.Context, n int) int {
	tr := sdktrace.NewTracerProvider(sdktrace.WithSampler(traceSampler(ratio))).Tracer("t")
	count := 0
	for range n {
		_, span := tr.Start(parent, "s")
		if span.SpanContext().IsSampled() {
			count++
		}
		span.End()
	}
	return count
}

func TestTraceSampler_RecordsTheShareAskedFor(t *testing.T) {
	const n = 20000
	require.Equal(t, n, recorded(nil, t.Context(), n))
	require.Equal(t, n, recorded(ptr(1), t.Context(), n))
	require.Zero(t, recorded(ptr(0), t.Context(), n))
	// Eight standard deviations around a tenth.
	require.InDelta(t, n/10, recorded(ptr(0.1), t.Context(), n), 340)
}

// The Rack where a trace starts decides: the next ones follow, whatever their
// own share is.
func TestTraceSampler_FollowsTheDecisionOfTheMessage(t *testing.T) {
	from := func(flags trace.TraceFlags) context.Context {
		return trace.ContextWithRemoteSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{
			TraceID: trace.TraceID{1}, SpanID: trace.SpanID{1}, TraceFlags: flags, Remote: true,
		}))
	}
	require.Equal(t, 10, recorded(ptr(0), from(trace.FlagsSampled), 10))
	require.Zero(t, recorded(ptr(1), from(0), 10))
}

// A message whose trace is not recorded still carries its trace ID, which
// joins its log lines and tap records.
func TestInstrumentedBus_KeepsTheTraceIDOfAnUnrecordedTrace(t *testing.T) {
	mock := bus.NewMockBus()
	ctx, span := sdktrace.NewTracerProvider(sdktrace.WithSampler(traceSampler(ptr(0)))).Tracer("t").Start(t.Context(), "s")
	defer span.End()
	require.False(t, span.IsRecording())
	require.NoError(t, NewInstrumentedBus(mock, nil).Publish(ctx, "x", fluxmsg.New()))
	require.Equal(t, span.SpanContext().TraceID().String(), mock.GetMessages("x")[0].TraceID)
}

func TestUnsentSpans_CountsWhatFailedAndWhatDidNotFit(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	ms, err := NewMetrics(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("t"))
	require.NoError(t, err)
	defer SetMetrics(SetMetrics(ms))
	var out bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&out, nil)))
	defer slog.SetDefault(old)

	u := &unsentSpans{waiting: 100}
	tr := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(u)).Tracer("t")
	end := func(n int) {
		for range n {
			_, s := tr.Start(t.Context(), "s")
			s.End()
		}
	}
	warnings := func() int { return strings.Count(out.String(), "spans did not get to the bus") }
	now := time.Now()

	// All of these can still be waiting.
	end(110)
	u.exported(10, nil, now)
	require.Zero(t, warnings())

	// A timeout: the client may still send them.
	u.exported(0, nil, now)
	end(10)
	u.exported(10, context.DeadlineExceeded, now)
	require.Zero(t, warnings())

	// 10 of an export that failed, and 30 that the queue had no room for.
	end(40)
	u.exported(10, errors.New("no answer"), now)
	require.Equal(t, 1, warnings())
	require.Contains(t, out.String(), "at_least=40 since_start=40")

	// Quiet for a minute, then with what was not said.
	u.exported(5, errors.New("no answer"), now.Add(time.Second))
	require.Equal(t, 1, warnings())
	u.exported(5, errors.New("no answer"), now.Add(time.Minute))
	require.Equal(t, 2, warnings())
	require.Contains(t, out.String(), "at_least=10 since_start=50")

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))
	var total int64
	for _, m := range rm.ScopeMetrics[0].Metrics {
		if m.Name == "flux.telemetry.spans_unsent" {
			total = m.Data.(metricdata.Sum[int64]).DataPoints[0].Value
		}
	}
	require.Equal(t, int64(50), total)
}

func TestExportErrorLog_LogsOneAMinute(t *testing.T) {
	var out bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&out, nil)))
	defer slog.SetDefault(old)
	l := &exportErrorLog{}
	for range 5 {
		l.Handle(errors.New("no answer"))
	}
	require.Equal(t, 1, strings.Count(out.String(), "\n"))
	l.last = l.last.Add(-telemetryQuietFor)
	l.Handle(errors.New("no answer"))
	require.Contains(t, out.String(), "similar_not_logged=4")
}
