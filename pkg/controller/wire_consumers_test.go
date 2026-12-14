// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"log/slog"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/bus"
	"github.com/jaab-tech/fluxrig/pkg/registry"
)

type listedRacks []string

func (l listedRacks) List(context.Context, string) ([]*registry.Rack, error) {
	out := make([]*registry.Rack, 0, len(l))
	for _, name := range l {
		out = append(out, &registry.Rack{Name: name})
	}
	return out, nil
}

func (l listedRacks) GetRackByName(context.Context, string) (uuid.UUID, error) {
	return uuid.Nil, registry.ErrNotFound
}

type recordingPruner struct{ keep map[string]bool }

func (p *recordingPruner) PruneWireConsumers(_ context.Context, keep map[string]bool) ([]string, error) {
	p.keep = keep
	return nil, nil
}

// The Mixer keeps the consumer of every wire the active scenario reads from
// the bus, on every Rack that runs its consumer: the pinned one, and every
// listed Rack for a gear that runs on every Rack.
func TestWireConsumers_NameEveryWireOnEveryRackThatReadsIt(t *testing.T) {
	c := NewScenarioController(slog.Default(), nil, listedRacks{"rack-a", "rack-b", "rack-c"}, nil, nil, uuid.Nil, 0)
	c.active = &registry.Scenario{
		Gears: []registry.GearSpec{
			{Name: "src", Deploy: "rack-a"},
			{Name: "pinned", Deploy: "rack-b"},
			{Name: "everywhere"},
		},
		Wires: []registry.WireSpec{
			{From: "src.out", To: "pinned.in"},
			{From: "src.out", To: "everywhere.in"},
		},
	}
	pruner := &recordingPruner{}
	c.SetWireConsumerPruner(pruner)
	require.NoError(t, c.PruneWireConsumers(context.Background()))

	const subject = "flux.msg.rack-a.src.out"
	want := map[string]bool{
		bus.WireConsumerName("rack-b", subject, "pinned.in"):     true,
		bus.WireConsumerName("rack-b", subject, "everywhere.in"): true,
		bus.WireConsumerName("rack-c", subject, "everywhere.in"): true,
		// On rack-a the wire to the gear that runs everywhere stays in memory.
	}
	assert.Equal(t, want, pruner.keep)
}

// Without an active scenario the Mixer does not know which consumers are in
// use, so it deletes none.
func TestPruneWireConsumers_NothingWithoutAnActiveScenario(t *testing.T) {
	c := NewScenarioController(slog.Default(), nil, listedRacks{"rack-a"}, nil, nil, uuid.Nil, 0)
	pruner := &recordingPruner{}
	c.SetWireConsumerPruner(pruner)
	require.NoError(t, c.PruneWireConsumers(context.Background()))
	assert.Nil(t, pruner.keep, "the pruner is not called")
}
