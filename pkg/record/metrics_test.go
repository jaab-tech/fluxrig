// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package record

import (
	"context"
	"testing"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestMetricsExportSealsFailuresAndQueries(t *testing.T) {
	m := &Metrics{}
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() { _ = provider.Shutdown(context.Background()) }()
	if err := m.Register(provider.Meter("record-test")); err != nil {
		t.Fatalf("register: %v", err)
	}
	m.Seal(3)
	m.SealFailed()
	m.SinkFailed()
	m.VerifyAttempt()
	m.VerifyFailed()
	m.QueryAttempt()
	m.Query(2)
	m.ExportAttempt()
	m.Export()
	m.RawFailed()
	m.Rejected(2)

	var got metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &got); err != nil {
		t.Fatalf("collect: %v", err)
	}
	want := map[string]int64{
		"flux.mixer.record.seals":                1,
		"flux.mixer.record.entries":              3,
		"flux.mixer.record.seal_failures":        1,
		"flux.mixer.record.sink_failures":        1,
		"flux.mixer.record.verify_failures":      1,
		"flux.mixer.record.verify_attempts":      1,
		"flux.mixer.record.queries":              1,
		"flux.mixer.record.query_entries":        2,
		"flux.mixer.record.query_attempts":       1,
		"flux.mixer.record.exports":              1,
		"flux.mixer.record.export_attempts":      1,
		"flux.mixer.record.raw_publish_failures": 1,
		"flux.mixer.record.rejected_entries":     2,
	}
	for _, scope := range got.ScopeMetrics {
		for _, item := range scope.Metrics {
			sum, ok := item.Data.(metricdata.Sum[int64])
			if !ok || len(sum.DataPoints) == 0 {
				continue
			}
			if value, ok := want[item.Name]; ok {
				if sum.DataPoints[0].Value != value {
					t.Errorf("%s = %d, want %d", item.Name, sum.DataPoints[0].Value, value)
				}
				delete(want, item.Name)
			}
		}
	}
	for name := range want {
		t.Errorf("metric %s was not exported", name)
	}
}
