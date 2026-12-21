// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/google/uuid"

	"github.com/jaab-tech/fluxrig/pkg/registry"
)

// kindDirectory lists nodes with their kind, or fails when err is set.
type kindDirectory struct {
	nodes []*registry.Rack
	err   error
}

func (d kindDirectory) List(context.Context, string) ([]*registry.Rack, error) { return d.nodes, d.err }
func (d kindDirectory) GetRackByName(context.Context, string) (uuid.UUID, error) {
	return uuid.Nil, nil
}

// A scenario never targets a node of another kind, even when it names one.
func TestScenario_TargetsOnlyRacks(t *testing.T) {
	dir := kindDirectory{nodes: []*registry.Rack{
		{Name: "rack-a"},
		{Name: "runner-a", Kind: registry.KindRobotRunner},
		{Name: "rack-b"},
	}}
	c := NewScenarioController(slog.Default(), nil, dir, nil, nil, uuid.Nil, 0)

	got := c.withoutOtherKinds(context.Background(), []string{"rack-a", "runner-a", "rack-b", "rack-new"})
	want := []string{"rack-a", "rack-b", "rack-new"}
	if len(got) != len(want) {
		t.Fatalf("targets = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("targets = %v, want %v", got, want)
		}
	}
}

// When the registry cannot be listed, the targets stay as they were.
func TestScenario_TargetsKeptWhenListFails(t *testing.T) {
	c := NewScenarioController(slog.Default(), nil, kindDirectory{err: errors.New("down")}, nil, nil, uuid.Nil, 0)
	got := c.withoutOtherKinds(context.Background(), []string{"rack-a", "runner-a"})
	if len(got) != 2 {
		t.Fatalf("targets = %v, want both kept", got)
	}
}
