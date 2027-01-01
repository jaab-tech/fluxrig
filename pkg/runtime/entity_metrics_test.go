// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/registry"
	"github.com/jaab-tech/fluxrig/pkg/sdk"
	"github.com/jaab-tech/fluxrig/pkg/telemetry"
)

// recordMetrics makes the runtime record into a reader the test reads back.
func recordMetrics(t *testing.T) *sdkmetric.ManualReader {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	ms, err := telemetry.NewMetrics(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("entity-metrics-test"))
	require.NoError(t, err)
	prev := telemetry.SetMetrics(ms)
	t.Cleanup(func() { telemetry.SetMetrics(prev) })
	return reader
}

type entityPoint struct {
	id    string
	value int64
}

// pointsOf reads a counter by the entity each of its points is attributed to.
func pointsOf(t *testing.T, reader *sdkmetric.ManualReader, name string) map[string]entityPoint {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	out := map[string]entityPoint{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			sum, ok := m.Data.(metricdata.Sum[int64])
			if m.Name != name || !ok {
				continue
			}
			for _, dp := range sum.DataPoints {
				n, _ := dp.Attributes.Value("flux.name")
				id, _ := dp.Attributes.Value("flux.id")
				p := out[n.AsString()]
				out[n.AsString()] = entityPoint{id: id.AsString(), value: p.value + dp.Value}
			}
		}
	}
	return out
}

// The scenario as the Mixer sends it: the gears carry the IDs of their ports,
// and the wire its own.
func identified() *registry.Scenario {
	sc := twoGears("rack-a", "rack-a", "")
	sc.Gears[0].Ports = map[string]uuid.UUID{"in": uuid.New(), "out": uuid.New()}
	sc.Gears[1].Ports = map[string]uuid.UUID{"in": uuid.New(), "out": uuid.New()}
	sc.Wires[0].ID = uuid.New()
	return sc
}

// What passes through a wire is counted on the output port it leaves by, on the
// input port it arrives at, and on the wire, each under the entity the Mixer
// assigned and a name built from the scenario.
func TestManager_CountsWhatPassesThroughEachPortAndWire(t *testing.T) {
	reader := recordMetrics(t)
	mgr, src, sink := newLaneManager(t, &deadBus{}, "rack-a")
	defer mgr.Shutdown()
	sc := identified()
	require.NoError(t, mgr.ApplyScenario(context.Background(), sc))

	emit := <-src.emit
	for i := 0; i < 3; i++ {
		emit(cardMessage())
	}
	require.NoError(t, mgr.lane.quiesce(context.Background()))
	require.Len(t, sink.received(), 3)

	out := pointsOf(t, reader, "flux.port.messages_out")
	assert.Equal(t, entityPoint{id: sc.Gears[0].Ports["out"].String(), value: 3}, out["src.out"])
	in := pointsOf(t, reader, "flux.port.messages_in")
	assert.Equal(t, entityPoint{id: sc.Gears[1].Ports["in"].String(), value: 3}, in["dst.in"])
	wires := pointsOf(t, reader, "flux.wire.messages_received")
	assert.Equal(t, entityPoint{id: sc.Wires[0].ID.String(), value: 3}, wires["src.out->dst.in"])
	assert.Empty(t, pointsOf(t, reader, "flux.wire.errors"))
}

// A port the Mixer registered besides in and out keeps its ID on the Rack.
func TestManager_KeepsTheIDOfANamedPortFromTheMixer(t *testing.T) {
	mgr, _, _ := newLaneManager(t, &deadBus{}, "rack-a")
	defer mgr.Shutdown()
	sc := identified()
	named := uuid.New()
	sc.Gears[0].Ports["out_scheme"] = named
	require.NoError(t, mgr.ApplyScenario(context.Background(), sc))
	assert.Equal(t, named, mgr.portID("src", "out_scheme"))
}

// A wire with no ID has no entity of its own: its ports are counted, it is not.
func TestManager_AWireWithNoIDIsNotCounted(t *testing.T) {
	reader := recordMetrics(t)
	mgr, src, sink := newLaneManager(t, &deadBus{}, "rack-a")
	defer mgr.Shutdown()
	require.NoError(t, mgr.ApplyScenario(context.Background(), twoGears("rack-a", "rack-a", "")))

	emit := <-src.emit
	emit(cardMessage())
	require.NoError(t, mgr.lane.quiesce(context.Background()))
	require.Len(t, sink.received(), 1)

	assert.Equal(t, int64(1), pointsOf(t, reader, "flux.port.messages_in")["dst.in"].value)
	assert.Empty(t, pointsOf(t, reader, "flux.wire.messages_received"))
}

// failingGear refuses every message.
type failingGear struct{ MockGear }

func (failingGear) Process(context.Context, *fluxmsg.FluxMsg) (*fluxmsg.FluxMsg, error) {
	return nil, errors.New("refused")
}

// A message the target gear fails to process is an error of the wire it came by.
func TestManager_CountsTheErrorsOfAWire(t *testing.T) {
	reader := recordMetrics(t)
	mgr, src, _ := newLaneManager(t, &deadBus{}, "rack-a")
	defer mgr.Shutdown()
	mgr.factory.Register("test_failing", func() sdk.NativeGear { return &failingGear{} })
	sc := identified()
	sc.Gears[1].Type = "test_failing"
	require.NoError(t, mgr.ApplyScenario(context.Background(), sc))

	emit := <-src.emit
	emit(cardMessage())
	emit(cardMessage())
	require.NoError(t, mgr.lane.quiesce(context.Background()))

	assert.Equal(t, entityPoint{id: sc.Wires[0].ID.String(), value: 2}, pointsOf(t, reader, "flux.wire.errors")["src.out->dst.in"])
	assert.Equal(t, int64(2), pointsOf(t, reader, "flux.wire.messages_received")["src.out->dst.in"].value)
}

// The span of a message its gear refused is an error; the others are not.
func TestManager_MarksTheSpanOfAFailedMessage(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)))
	t.Cleanup(func() { otel.SetTracerProvider(previous) })

	mgr, src, _ := newLaneManager(t, &deadBus{}, "rack-a")
	defer mgr.Shutdown()
	mgr.factory.Register("test_failing", func() sdk.NativeGear { return &failingGear{} })
	sc := identified()
	sc.Gears[1].Type = "test_failing"
	require.NoError(t, mgr.ApplyScenario(context.Background(), sc))
	emit := <-src.emit
	emit(cardMessage())
	require.NoError(t, mgr.lane.quiesce(context.Background()))

	got := map[string]codes.Code{}
	for _, s := range recorder.Ended() {
		got[s.Name()] = s.Status().Code
	}
	assert.Equal(t, map[string]codes.Code{"gear_output src": codes.Unset, "gear_process dst": codes.Error}, got)
}
