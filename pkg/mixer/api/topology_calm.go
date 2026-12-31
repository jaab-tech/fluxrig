// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/manager"
	"github.com/jaab-tech/fluxrig/pkg/record/controls"
	"github.com/jaab-tech/fluxrig/pkg/sdk"
	"github.com/jaab-tech/fluxrig/pkg/viz/calm"
	"github.com/jaab-tech/fluxrig/pkg/viz/topology"
)

// handleTopologyCalm describes the active scenario as a CALM architecture.
//
//	@Summary		The active scenario as a CALM architecture
//	@Description	The topology of the active scenario (Racks, the gears deployed to them, wires, sockets and the Mixer) as a CALM 1.4 architecture document, the same one that `fluxrig scenario calm` writes. A node says what it stands for in metadata.fluxrig (its kind, and the name of the Rack or gear), so a client can show the state of each. The ports of a gear, the socket of an I/O gear and the bus of the Mixer are interfaces of their node. A connects relationship names the interfaces it joins, and the protocol is on the interface. The socket of an ISO 8583 gear names the message specification of the codec wired to it, when the content store holds it: its version and SHA-256, and its URL when api.public_url is set. With the audit trail on, the node of the Mixer has the controls of the FINOS Common Cloud Controls that concern it. Irregularities of the topology, such as a wire to a gear no one defines, are in metadata.fluxrig.problems.
//	@Tags			topology
//	@Produce		json
//	@Success		200	{object}	calm.Architecture
//	@Failure		404	{string}	string	"no scenario is active"
//	@Failure		503	{string}	string	"the scenario controller is not ready"
//	@Router			/topology/calm [get]
func (s *Server) handleTopologyCalm(w http.ResponseWriter, r *http.Request) {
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
	s.writeCalm(r.Context(), w, content, "the active scenario", http.StatusInternalServerError)
}

// handleScenarioCalm describes one stored version of a scenario as a CALM
// architecture, active or not.
//
//	@Summary		A stored scenario as a CALM architecture
//	@Description	The topology of one version of a scenario in the content store, as GET /topology/calm describes the active one: Racks, the gears deployed to them, wires, sockets and the Mixer, as a CALM 1.4 architecture document. The version does not need to be active, and nothing runs it: the document describes the scenario, not the state of a deployment. Irregularities of the topology are in metadata.fluxrig.problems.
//	@Tags			scenario
//	@Produce		json
//	@Param			name	path		string	true	"Scenario name"
//	@Param			tag		path		string	true	"Version tag, or 'latest'"
//	@Success		200		{object}	calm.Architecture
//	@Failure		404		{string}	string	"no scenario of that name and tag"
//	@Failure		422		{string}	string	"the stored document is not a scenario the visualizers can read"
//	@Failure		501		{string}	string	"this store holds no scenarios in the content store"
//	@Failure		503		{string}	string	"the store does not answer: retry"
//	@Router			/scenarios/{name}/{tag}/calm [get]
func (s *Server) handleScenarioCalm(w http.ResponseWriter, r *http.Request) {
	if s.specs == nil {
		http.Error(w, "no content store is configured", http.StatusServiceUnavailable)
		return
	}
	reader, ok := s.specs.(manager.ScenarioReader)
	if !ok {
		http.Error(w, "this store holds no scenarios in the content store", http.StatusNotImplemented)
		return
	}
	name := fluxmsg.SubjectToken(r.PathValue("name"))
	content, err := reader.LoadScenario(r.Context(), name, r.PathValue("tag"))
	if err != nil {
		s.writeError(w, err, err.Error(), scenarioReadStatus(err))
		return
	}
	// A stored document was checked on upload, so a document the visualizers
	// cannot read is a fault of the document, not of the server.
	s.writeCalm(r.Context(), w, content, "the scenario "+name+":"+r.PathValue("tag"), http.StatusUnprocessableEntity)
}

// writeCalm writes a scenario document as a CALM architecture. what names the
// scenario in an error, and failed is the status of a document that cannot be
// described.
func (s *Server) writeCalm(ctx context.Context, w http.ResponseWriter, content []byte, what string, failed int) {
	sc, notes, err := topology.ParseScenario(content)
	if err != nil {
		http.Error(w, fmt.Sprintf("cannot describe %s: %v", what, err), failed)
		return
	}
	opts := []calm.Option{calm.WithSpecs(s.messageSpecs(ctx))}
	if s.trail != nil {
		opts = append(opts, calm.WithMixerControls(controls.ForMixer(s.recordSinkKind())))
	}
	arch, problems, err := calm.Generate(sc, s.gearManifests(), opts...)
	if err != nil {
		http.Error(w, fmt.Sprintf("cannot describe %s: %v", what, err), failed)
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

// messageSpecs finds the message specification of an ISO 8583 socket in the
// content store. A spec_path that names a file is a file of the Rack, which the
// Mixer does not read, so that socket gets none.
func (s *Server) messageSpecs(ctx context.Context) calm.SpecLookup {
	return func(ref string) (calm.MessageSpec, bool) {
		if s.specs == nil || calm.IsSpecFile(ref) {
			return calm.MessageSpec{}, false
		}
		content, err := s.specs.Load(ctx, ref)
		if err != nil {
			return calm.MessageSpec{}, false
		}
		base := ""
		if s.cfg != nil && s.cfg.API.PublicURL != "" {
			base = strings.TrimRight(s.cfg.API.PublicURL, "/") + "/api/v1/specs"
		}
		return calm.DescribeSpec(content, calm.SpecAddress(base, ref))
	}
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
