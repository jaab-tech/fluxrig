// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"fmt"
	"net/http"

	"gopkg.in/yaml.v3"

	"github.com/jaab-tech/fluxrig/pkg/sdk"
	"github.com/jaab-tech/fluxrig/pkg/viz/calm"
	"github.com/jaab-tech/fluxrig/pkg/viz/topology"
)

// handleTopologyCalm describes the active scenario as a CALM architecture.
//
//	@Summary		The active scenario as a CALM architecture
//	@Description	The topology of the active scenario (Racks, the gears deployed to them, wires, sockets and the Mixer) as a CALM 1.3 architecture document, the same one that `fluxrig scenario calm` writes. A node says what it stands for in metadata.fluxrig (its kind, and the name of the Rack or gear), so a client can show the state of each. Irregularities of the topology, such as a wire to a gear no one defines, are in metadata.fluxrig.problems.
//	@Tags			topology
//	@Produce		json
//	@Success		200	{object}	calm.Architecture
//	@Failure		404	{string}	string	"no scenario is active"
//	@Failure		503	{string}	string	"the scenario controller is not ready"
//	@Router			/topology/calm [get]
func (s *Server) handleTopologyCalm(w http.ResponseWriter, _ *http.Request) {
	if s.scenarioCtrl == nil {
		http.Error(w, "scenario controller not initialized", http.StatusServiceUnavailable)
		return
	}
	active := s.scenarioCtrl.GetActiveScenario()
	if active == nil {
		http.Error(w, "No active scenario", http.StatusNotFound)
		return
	}
	// The active scenario is read back through its YAML, as the lenient parser
	// of the visualizers reads any scenario: one model of a scenario for the
	// CLI and for the API.
	content, err := yaml.Marshal(active)
	if err != nil {
		http.Error(w, fmt.Sprintf("cannot describe the active scenario: %v", err), http.StatusInternalServerError)
		return
	}
	sc, notes, err := topology.ParseScenario(content)
	if err != nil {
		http.Error(w, fmt.Sprintf("cannot describe the active scenario: %v", err), http.StatusInternalServerError)
		return
	}
	arch, problems, err := calm.Generate(sc, s.gearManifests())
	if err != nil {
		http.Error(w, fmt.Sprintf("cannot describe the active scenario: %v", err), http.StatusInternalServerError)
		return
	}
	if all := append(notes, problems...); len(all) > 0 {
		if inner, ok := arch.Metadata[calm.MetadataKey].(map[string]any); ok {
			inner["problems"] = all
		}
	}
	doc, err := calm.Marshal(arch)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(doc)
}

// gearManifests looks gear types up in the factory of this Mixer. With no
// factory the generator classifies gears by the prefix of their type.
func (s *Server) gearManifests() topology.ManifestLookup {
	return func(gearType string) (sdk.Manifest, bool) {
		if s.gearFactory == nil {
			return sdk.Manifest{}, false
		}
		return s.gearFactory.Manifest(gearType)
	}
}
