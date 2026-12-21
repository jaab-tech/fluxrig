// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/idgen"
	"github.com/jaab-tech/fluxrig/pkg/registry"
)

func wiredScenario() *registry.Scenario {
	return &registry.Scenario{
		Meta: registry.ScenarioMeta{Name: "wired", Version: "1.0.0"},
		Gears: []registry.GearSpec{
			{Name: "router", Type: "conductor"},
			{Name: "issuer", Type: "conductor"},
		},
		Wires: []registry.WireSpec{
			{From: "router.out_scheme", To: "issuer.in_request"},
			{From: "issuer.out", To: "router.in"},
		},
	}
}

// Each port a wire uses gets an entity, like in and out, and the scenario sent
// to the Racks carries its ID; registering again keeps the same IDs.
func TestRegisterScenarioEntities_GivesEveryWiredPortAnID(t *testing.T) {
	store, err := newFixtureStore(slog.Default(), ":memory:")
	require.NoError(t, err)
	require.NoError(t, store.Migrate(context.Background()))
	mixerID := uuid.New()
	gen, _ := idgen.New(mixerID)
	sc := NewScenarioController(slog.Default(), store.topo, store, store, gen, mixerID, time.Second)
	ctx := context.Background()

	s := wiredScenario()
	require.NoError(t, sc.registerScenarioEntities(ctx, s, false))

	out := s.Gears[0].Ports["out_scheme"]
	in := s.Gears[1].Ports["in_request"]
	require.NotEqual(t, uuid.Nil, out)
	require.NotEqual(t, uuid.Nil, in)
	for name, id := range map[string]uuid.UUID{"router.out_scheme": out, "issuer.in_request": in} {
		got, err := store.GetEntityIDByName(ctx, name)
		require.NoError(t, err, name)
		assert.Equal(t, id, got, name)
	}
	// in and out are there as before, and no port a wire does not use is added.
	assert.Len(t, s.Gears[0].Ports, 3)
	assert.Len(t, s.Gears[1].Ports, 3)

	again := wiredScenario()
	require.NoError(t, sc.registerScenarioEntities(ctx, again, false))
	assert.Equal(t, out, again.Gears[0].Ports["out_scheme"])
	assert.Equal(t, in, again.Gears[1].Ports["in_request"])
}

func TestWireEnd(t *testing.T) {
	for endpoint, want := range map[string][2]string{
		"router.out":        {"router", "out"},
		"rack-a.router.out": {"router", "out"},
	} {
		gear, port, ok := wireEnd(endpoint)
		assert.True(t, ok, endpoint)
		assert.Equal(t, want, [2]string{gear, port}, endpoint)
	}
	for _, bad := range []string{"router", "a.b.c.d", ".out", "router."} {
		_, _, ok := wireEnd(bad)
		assert.False(t, ok, bad)
	}
}
