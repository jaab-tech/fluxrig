// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package telemetry_test

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/jaab-tech/fluxrig/pkg/bus"
	"github.com/jaab-tech/fluxrig/pkg/idgen"
	"github.com/jaab-tech/fluxrig/pkg/telemetry"
)

// pointsOf returns one Sum metric per name, each with one point.
func pointsOf(names ...string) *metricdata.ResourceMetrics {
	ms := make([]metricdata.Metrics, 0, len(names))
	for i, n := range names {
		ms = append(ms, metricdata.Metrics{
			Name: n,
			Data: metricdata.Sum[int64]{DataPoints: []metricdata.DataPoint[int64]{{Value: int64(i + 1)}}},
		})
	}
	return &metricdata.ResourceMetrics{ScopeMetrics: []metricdata.ScopeMetrics{{Metrics: ms}}}
}

func TestMetricExporter_OneBatchPerExport(t *testing.T) {
	mockBus := bus.NewMockBus()
	gen, _ := idgen.New(uuid.New())
	writer := telemetry.NewNatsWriter(mockBus, uuid.New(), "rack-a", "flux.telemetry", gen, 0)

	if err := telemetry.NewMetricExporter(writer, 0).Export(context.Background(), pointsOf("a", "b", "c")); err != nil {
		t.Fatalf("Export: %v", err)
	}

	msgs := mockBus.GetMessages("flux.telemetry.rack-a.metrics")
	if len(msgs) != 1 {
		t.Fatalf("want 1 message for 3 points, got %d", len(msgs))
	}
	if got := msgs[0].Metadata["type"]; got != "telemetry.batch.metrics" {
		t.Errorf("type = %q, want telemetry.batch.metrics", got)
	}
	batch, ok := msgs[0].Data["batch"].([]any)
	if !ok || len(batch) != 3 {
		t.Fatalf("want a batch of 3 points, got %#v", msgs[0].Data["batch"])
	}
	for i, want := range []string{"a", "b", "c"} {
		if got := batch[i].(map[string]interface{})["name"]; got != want {
			t.Errorf("point %d name = %v, want %s", i, got, want)
		}
	}
}

func TestMetricExporter_SplitsAtMaxBatch(t *testing.T) {
	mockBus := bus.NewMockBus()
	gen, _ := idgen.New(uuid.New())
	writer := telemetry.NewNatsWriter(mockBus, uuid.New(), "rack-a", "flux.telemetry", gen, 0)

	if err := telemetry.NewMetricExporter(writer, 2).Export(context.Background(), pointsOf("a", "b", "c", "d", "e")); err != nil {
		t.Fatalf("Export: %v", err)
	}

	msgs := mockBus.GetMessages("flux.telemetry.rack-a.metrics")
	var sizes []int
	for _, m := range msgs {
		sizes = append(sizes, len(m.Data["batch"].([]any)))
	}
	if fmt.Sprint(sizes) != "[2 2 1]" {
		t.Errorf("batch sizes = %v, want [2 2 1]", sizes)
	}
}

func TestMetricExporter_NothingToSend(t *testing.T) {
	mockBus := bus.NewMockBus()
	gen, _ := idgen.New(uuid.New())
	writer := telemetry.NewNatsWriter(mockBus, uuid.New(), "rack-a", "flux.telemetry", gen, 0)

	if err := telemetry.NewMetricExporter(writer, 0).Export(context.Background(), pointsOf()); err != nil {
		t.Fatalf("Export: %v", err)
	}
	if msgs := mockBus.GetMessages("flux.telemetry.rack-a.metrics"); len(msgs) != 0 {
		t.Errorf("want no message for an empty export, got %d", len(msgs))
	}
}

// A reader must see every gauge of a batch from the same batch. The writer
// sets the same value on every entity, batch after batch; a reader that sees
// two values at once saw part of a batch.
func TestMetricsCache_SetGaugesIsAllOrNothing(t *testing.T) {
	cache := telemetry.NewMetricsCache()
	ids := make([]uuid.UUID, 20)
	for i := range ids {
		ids[i] = uuid.New()
	}
	batchOf := func(v float64) []telemetry.GaugeUpdate {
		u := make([]telemetry.GaugeUpdate, len(ids))
		for i, id := range ids {
			u[i] = telemetry.GaugeUpdate{EntityID: id, EntityName: fmt.Sprint("e", i), Name: "flux.port.messages_in", Value: v}
		}
		return u
	}
	cache.SetGauges(batchOf(0))

	const batches = 2000
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for v := 1; v <= batches; v++ {
			cache.SetGauges(batchOf(float64(v)))
		}
	}()

	torn := make(chan string, 1)
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				stats := cache.GetAllStats()
				first := stats[0].Metrics["flux.port.messages_in"]
				for _, s := range stats[1:] {
					m := s.Metrics["flux.port.messages_in"]
					if m.Value != first.Value || !m.Timestamp.Equal(first.Timestamp) {
						select {
						case torn <- fmt.Sprintf("saw %v and %v in one read", first.Value, m.Value):
						default:
						}
						return
					}
				}
				if first.Value == batches {
					return
				}
			}
		}()
	}
	wg.Wait()
	select {
	case msg := <-torn:
		t.Fatal(msg)
	default:
	}
}

// Each point says what its value means: a counter is what was counted since
// the point before, a balance and a gauge are the value at that time.
func TestMetricExporter_SendsTypeAndUnit(t *testing.T) {
	mockBus := bus.NewMockBus()
	gen, _ := idgen.New(uuid.New())
	writer := telemetry.NewNatsWriter(mockBus, uuid.New(), "rack-a", "flux.telemetry", gen, 0)
	one := []metricdata.DataPoint[int64]{{Value: 1}}
	rm := &metricdata.ResourceMetrics{ScopeMetrics: []metricdata.ScopeMetrics{{Metrics: []metricdata.Metrics{
		{Name: "counted", Unit: "{message}", Data: metricdata.Sum[int64]{DataPoints: one, Temporality: metricdata.DeltaTemporality, IsMonotonic: true}},
		{Name: "balance", Data: metricdata.Sum[int64]{DataPoints: one, Temporality: metricdata.CumulativeTemporality}},
		{Name: "level", Data: metricdata.Gauge[int64]{DataPoints: one}},
		{Name: "took", Unit: "ms", Data: metricdata.Histogram[float64]{DataPoints: []metricdata.HistogramDataPoint[float64]{{Count: 1, Sum: 2}}, Temporality: metricdata.DeltaTemporality}},
	}}}}
	if err := telemetry.NewMetricExporter(writer, 0).Export(context.Background(), rm); err != nil {
		t.Fatalf("Export: %v", err)
	}
	got := map[string]string{}
	for _, item := range mockBus.GetMessages("flux.telemetry.rack-a.metrics")[0].Data["batch"].([]any) {
		p := item.(map[string]interface{})
		got[p["name"].(string)] = fmt.Sprintf("%v %v", p["type"], p["unit"])
	}
	want := map[string]string{
		"counted": "counter {message}", "balance": "gauge ", "level": "gauge ",
		"took.sum": "counter ms", "took.count": "counter ms",
	}
	for name, w := range want {
		if got[name] != w {
			t.Errorf("%s = %q, want %q", name, got[name], w)
		}
	}
}
