// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package duckdb

import (
	"context"
	"testing"

	"github.com/google/uuid"
)

// The scenario entities list with their type and attributes, and the node
// rows that an older Mixer kept in the same table stay out.
func TestListEntities_ScenarioEntities(t *testing.T) {
	s := logStore(t)
	ctx := context.Background()
	mixer, rack := uuid.New(), uuid.New()
	scen, gear, port := uuid.New(), uuid.New(), uuid.New()
	if err := s.RegisterScenario(ctx, scen, "showcase", "v2.3.1", 1, 0, mixer); err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterGear(ctx, gear, "decode-request", "iso8583", "server", ":18583", "", scen, rack, map[string]uuid.UUID{"out": port}, mixer); err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterPort(ctx, port, "out", 7, gear, scen, rack, mixer); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`INSERT INTO registry (entity_id, type_id, name, secret) VALUES (?, 4, 'old-rack', 'hidden')`, uuid.New()); err != nil {
		t.Fatal(err)
	}

	got, err := s.ListEntities(ctx)
	if err != nil {
		t.Fatal(err)
	}
	types := map[string]string{}
	for _, e := range got {
		types[e.Name] = e.Type
	}
	want := map[string]string{"showcase": "SCENARIO", "decode-request": "GEAR", "out": "PORT_OUTPUT"}
	if len(types) != len(want) {
		t.Fatalf("entities = %v, want %v", types, want)
	}
	for n, ty := range want {
		if types[n] != ty {
			t.Fatalf("entities = %v, want %v", types, want)
		}
	}
	for _, e := range got {
		if e.Name == "decode-request" {
			if e.Attributes["gear_type"] != "iso8583" || e.MachineID != rack {
				t.Errorf("gear = %+v", e)
			}
		}
		if e.Name == "showcase" && e.Version != "v2.3.1" {
			t.Errorf("scenario version = %q", e.Version)
		}
	}
}
