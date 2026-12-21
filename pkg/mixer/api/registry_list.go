// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"

	"github.com/jaab-tech/fluxrig/pkg/registry"
)

// EntityLister lists records of the registry.
type EntityLister interface {
	ListEntities(ctx context.Context) ([]registry.Entity, error)
}

// ActiveReader reads the active-scenario pointer.
type ActiveReader interface {
	GetActive(ctx context.Context) (registry.ActiveScenario, error)
}

// SetRegistryListing attaches what GET /api/v1/registry reads: the node
// records and the active pointer of the shared registry, and the scenario
// entities that this Mixer registered. Without it the route answers 501.
func (s *Server) SetRegistryListing(nodes EntityLister, active ActiveReader, scenario EntityLister) {
	s.registryNodes, s.registryActive, s.registryScenario = nodes, active, scenario
}

// ActivePointer is the active-scenario pointer, without the scenario file.
type ActivePointer struct {
	Name    string `json:"name"`
	Version string `json:"version"`
	// ActivatedAt is when the scenario was activated, in Unix nanoseconds.
	// Zero for a pointer written before the field existed.
	ActivatedAt int64 `json:"activated_at,omitempty"`
}

// RegistryListing is what the registry holds.
type RegistryListing struct {
	// Active is the active-scenario pointer, or null when no scenario is active.
	Active *ActivePointer `json:"active"`
	// Nodes are the Mixers, Racks, Snakes and other nodes that enrolled.
	Nodes []registry.Entity `json:"nodes"`
	// Scenario are the entities of the scenarios this Mixer registered:
	// the scenario, its gears, their ports and the wires.
	Scenario []registry.Entity `json:"scenario"`
	// Problems names each part that could not be read. The other parts are
	// still listed.
	Problems []string `json:"problems"`
}

// handleRegistry lists the registry.
//
//	@Summary		List the registry
//	@Description	The node records of the registry (Mixers, Racks, Snakes and nodes of other kinds) with their presence, the active-scenario pointer, and the entities of the scenarios this Mixer registered (the scenario, its gears, their ports and the wires), each with its entity ID. No secret and no configuration. A part that cannot be read is named in problems, and the other parts are still listed. A read session can call it.
//	@Tags			registry
//	@Produce		json
//	@Success		200	{object}	RegistryListing
//	@Failure		501	{string}	string	"this Mixer does not list its registry"
//	@Router			/registry [get]
func (s *Server) handleRegistry(w http.ResponseWriter, r *http.Request) {
	if s.registryNodes == nil && s.registryScenario == nil {
		http.Error(w, "this Mixer does not list its registry", http.StatusNotImplemented)
		return
	}
	ctx := r.Context()
	out := RegistryListing{Nodes: []registry.Entity{}, Scenario: []registry.Entity{}, Problems: []string{}}
	if s.registryNodes != nil {
		if nodes, err := s.registryNodes.ListEntities(ctx); err != nil {
			out.Problems = append(out.Problems, "The nodes cannot be read: "+err.Error())
		} else {
			out.Nodes = nodes
		}
	}
	if s.registryActive != nil {
		a, err := s.registryActive.GetActive(ctx)
		switch {
		case err == nil:
			out.Active = &ActivePointer{Name: a.Name, Version: a.Version, ActivatedAt: a.ActivatedAt}
		case errors.Is(err, registry.ErrNotFound):
		default:
			out.Problems = append(out.Problems, "The active pointer cannot be read: "+err.Error())
		}
	}
	if s.registryScenario != nil {
		if ents, err := s.registryScenario.ListEntities(ctx); err != nil {
			out.Problems = append(out.Problems, "The scenario entities cannot be read: "+err.Error())
		} else {
			out.Scenario = ents
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}
