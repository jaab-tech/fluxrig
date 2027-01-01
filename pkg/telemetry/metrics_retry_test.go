// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package telemetry_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/bus"
	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/idgen"
	"github.com/jaab-tech/fluxrig/pkg/telemetry"
)

// lossyBus fails a publish with err. With stored set the message arrives all
// the same, as when only its confirmation is lost.
type lossyBus struct {
	bus.Bus
	err    error
	stored bool
	tries  int
	got    []*fluxmsg.FluxMsg
}

func (b *lossyBus) Publish(_ context.Context, _ string, msg *fluxmsg.FluxMsg) error {
	b.tries++
	if b.err == nil || b.stored {
		b.got = append(b.got, msg)
	}
	return b.err
}

// names returns the metric names received, in order and once per FluxID, which
// is what the deduplication of the stream leaves.
func (b *lossyBus) names() []string {
	seen := map[uuid.UUID]bool{}
	var out []string
	for _, m := range b.got {
		if seen[m.FluxID] {
			continue
		}
		seen[m.FluxID] = true
		for _, p := range m.Data["batch"].([]any) {
			out = append(out, p.(map[string]any)["name"].(string))
		}
	}
	return out
}

func retryExporter(b bus.Bus, maxBatch int) *telemetry.MetricExporter {
	gen, _ := idgen.New(uuid.New())
	return telemetry.NewMetricExporter(telemetry.NewNatsWriter(b, uuid.New(), "rack-a", "flux.telemetry", gen, 0), maxBatch)
}

// What was counted while the bus was away arrives when it is back, oldest
// first, and an export does not wait for one timeout per kept message.
func TestMetricExporter_SendsAgainWhatTheBusDidNotTake(t *testing.T) {
	b := &lossyBus{err: errors.New("no answer")}
	exp := retryExporter(b, 0)
	require.Error(t, exp.Export(t.Context(), pointsOf("first")))
	require.Error(t, exp.Export(t.Context(), pointsOf("second")))
	require.Equal(t, 2, b.tries)

	b.err = nil
	require.NoError(t, exp.Export(t.Context(), pointsOf("third")))
	require.Equal(t, []string{"first", "second", "third"}, b.names())

	require.NoError(t, exp.Export(t.Context(), pointsOf("fourth")))
	require.Len(t, b.got, 4)
}

// A message that arrived without its confirmation is sent again with the same
// FluxID, which the stream deduplicates on.
func TestMetricExporter_SendsAgainTheSameMessage(t *testing.T) {
	b := &lossyBus{err: context.DeadlineExceeded, stored: true}
	exp := retryExporter(b, 0)
	require.Error(t, exp.Export(t.Context(), pointsOf("first")))
	b.err = nil
	require.NoError(t, exp.Export(t.Context(), pointsOf("second")))
	require.Len(t, b.got, 3)
	require.Equal(t, []string{"first", "second"}, b.names())
}

// A message the bus refuses for what it is does not hold back the next ones.
func TestMetricExporter_DropsAMessageTheBusRefuses(t *testing.T) {
	b := &lossyBus{err: fmt.Errorf("%w: too large", bus.ErrInvalidMessage)}
	exp := retryExporter(b, 0)
	require.ErrorIs(t, exp.Export(t.Context(), pointsOf("refused")), bus.ErrInvalidMessage)
	b.err = nil
	require.NoError(t, exp.Export(t.Context(), pointsOf("next")))
	require.Equal(t, []string{"next"}, b.names())
}

// A bus that stays away does not make the exporter grow without end: it keeps
// the newest points.
func TestMetricExporter_KeepsABoundedNumberOfPoints(t *testing.T) {
	names := make([]string, 1000)
	b := &lossyBus{err: errors.New("no answer")}
	exp := retryExporter(b, len(names))
	for i := range 25 {
		for j := range names {
			names[j] = fmt.Sprintf("%d", i)
		}
		require.Error(t, exp.Export(t.Context(), pointsOf(names...)))
	}
	b.err = nil
	require.NoError(t, exp.Export(t.Context(), pointsOf("last")))
	got := b.names()
	require.Len(t, got, 20001)
	require.Equal(t, "5", got[0])
	require.Equal(t, "last", got[len(got)-1])
}
