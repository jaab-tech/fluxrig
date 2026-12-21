// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package telemetry_test

import (
	"testing"

	"github.com/google/uuid"

	"github.com/jaab-tech/fluxrig/pkg/idgen"
	"github.com/jaab-tech/fluxrig/pkg/telemetry"
)

// The exporters send no entity type: the cache reads it from the entity ID.
func TestMetricsCache_TypesAnEntityFromItsID(t *testing.T) {
	gen, err := idgen.New(uuid.New())
	if err != nil {
		t.Fatal(err)
	}
	cache := telemetry.NewMetricsCache()
	cases := map[uuid.UUID]string{
		gen.NewEntityID(idgen.EntityMixer):      "MIXER",
		gen.NewEntityID(idgen.EntityRack):       "RACK",
		gen.NewEntityID(idgen.EntityGear):       "GEAR",
		gen.NewEntityID(idgen.EntityPortOutput): "PORT_OUTPUT",
		gen.NewEntityID(idgen.EntityWire):       "WIRE",
		uuid.New():                              "", // not made by idgen
	}
	updates := make([]telemetry.GaugeUpdate, 0, len(cases))
	for id := range cases {
		updates = append(updates, telemetry.GaugeUpdate{EntityID: id, EntityName: id.String(), Name: "m", Value: 1})
	}
	cache.SetGauges(updates)
	for id, want := range cases {
		if got := cache.GetStats(id).EntityType; got != want {
			t.Errorf("entity_type of %s: got %q, want %q", id, got, want)
		}
	}
}

// A type given by the caller is kept.
func TestMetricsCache_KeepsAGivenType(t *testing.T) {
	gen, err := idgen.New(uuid.New())
	if err != nil {
		t.Fatal(err)
	}
	cache := telemetry.NewMetricsCache()
	id := gen.NewEntityID(idgen.EntityGear)
	cache.SetGauge(id, "m", 1, "g", "OTHER")
	if got := cache.GetStats(id).EntityType; got != "OTHER" {
		t.Errorf("entity_type: got %q, want OTHER", got)
	}
}
