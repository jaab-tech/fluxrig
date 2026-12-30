// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/manager"
	"github.com/jaab-tech/fluxrig/pkg/registry"
)

// handleScenarioHistory lists every version of one scenario, newest first.
//
//	@Summary		List the versions of a scenario
//	@Description	Every version of one scenario in the content store, newest first, with its hash. The name is normalised as an upload normalises it.
//	@Tags			scenario
//	@Produce		json
//	@Param			name	path		string	true	"Scenario name"
//	@Success		200		{array}		ScenarioSummary
//	@Failure		404		{string}	string	"no scenario of that name"
//	@Failure		503		{string}	string	"the store does not answer: retry"
//	@Router			/scenarios/{name} [get]
func (s *Server) handleScenarioHistory(w http.ResponseWriter, r *http.Request) {
	if s.specs == nil {
		http.Error(w, "no content store is configured", http.StatusServiceUnavailable)
		return
	}
	name := fluxmsg.SubjectToken(r.PathValue("name"))
	items, err := s.specs.History(r.Context(), manager.KindScenario, name)
	if err != nil {
		s.writeError(w, err, err.Error(), scenarioReadStatus(err))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(s.markActive(summariseScenarios(items)))
}

// handleScenarioList lists every version of every scenario in the content
// store, with the one that runs marked active.
//
//	@Summary		List the scenarios in the content store
//	@Description	Every version of every scenario, by name and then newest first, with its hash. The version that the Mixer runs as its active scenario has "active": true.
//	@Tags			scenario
//	@Produce		json
//	@Success		200	{array}		ScenarioSummary
//	@Failure		501	{string}	string	"this store holds no scenarios in the content store"
//	@Failure		503	{string}	string	"the store does not answer: retry"
//	@Router			/scenarios [get]
func (s *Server) handleScenarioList(w http.ResponseWriter, r *http.Request) {
	if s.specs == nil {
		http.Error(w, "no content store is configured", http.StatusServiceUnavailable)
		return
	}
	lister, ok := s.specs.(manager.ScenarioLister)
	if !ok {
		http.Error(w, "this store holds no scenarios in the content store", http.StatusNotImplemented)
		return
	}
	items, err := lister.ListScenarios(r.Context())
	if err != nil {
		s.writeError(w, err, err.Error(), scenarioReadStatus(err))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(s.markActive(summariseScenarios(items)))
}

// markActive sets Active on the version of the active scenario. The Mixer knows
// the name and the version that the document declared, which the store files
// under the same name and tag unless an upload named another.
func (s *Server) markActive(list []ScenarioSummary) []ScenarioSummary {
	if s.scenarioCtrl == nil {
		return list
	}
	name, version := s.scenarioCtrl.CurrentName(), s.scenarioCtrl.CurrentVersion()
	if name == "" || name == "none" || version == "" || version == "none" {
		return list
	}
	name, tag := fluxmsg.SubjectToken(name), manager.SemverTag(version)
	for i := range list {
		list[i].Active = list[i].Name == name && list[i].Tag == tag
	}
	return list
}

// activeScenarioIdentity says which version of the content store the active
// scenario is: its URN and the hash of its bytes, as an activation records
// them. Both are empty when no scenario is active, or when the active one is not
// in the store (imported without being filed), because then there are no bytes
// to name.
func (s *Server) activeScenarioIdentity(ctx context.Context) (urn, hash string) {
	lister, ok := s.specs.(manager.ScenarioLister)
	if !ok || s.scenarioCtrl == nil {
		return "", ""
	}
	items, err := lister.ListScenarios(ctx)
	if err != nil {
		return "", ""
	}
	for _, v := range s.markActive(summariseScenarios(items)) {
		if v.Active {
			return v.URN, v.Hash
		}
	}
	return "", ""
}

// ScenarioSummary is one version of a scenario, as the store recorded it.
type ScenarioSummary struct {
	Name       string     `json:"name" example:"payment-switch"`
	Tag        string     `json:"tag" example:"v1.0.0"`
	Hash       string     `json:"hash" example:"5dd8f432c33bc7a61f4cd49c8933e34a94f5586f60b878e99cdb51314ef6eacb"`
	URN        string     `json:"urn" example:"payment-switch:v1.0.0"`
	Size       int64      `json:"size" example:"2048"`
	ImportedAt *time.Time `json:"imported_at,omitempty" example:"2026-12-08T12:00:00Z"`
	Latest     bool       `json:"latest" example:"true"`
	// Active is set on the version that the Mixer runs as its active scenario.
	Active bool `json:"active,omitempty" example:"true"`
	// Retired is set on a version an operator withdrew: it is not activated
	// until it is restored.
	Retired *manager.Retirement `json:"retired,omitempty"`
}

// summariseScenarios keeps the scenarios of a listing: the spec summary drops
// them, since the spec endpoints serve specs only.
func summariseScenarios(items []manager.ArtifactInfo) []ScenarioSummary {
	out := make([]ScenarioSummary, 0, len(items))
	for _, it := range items {
		if it.Kind != manager.KindScenario {
			continue
		}
		s := ScenarioSummary{
			Name: it.Name, Tag: it.Tag, Hash: it.Hash, URN: it.Name + ":" + it.Tag,
			Size: it.Size, Latest: it.Latest, Retired: it.Retired,
		}
		if !it.ImportedAt.IsZero() {
			at := it.ImportedAt.UTC()
			s.ImportedAt = &at
		}
		out = append(out, s)
	}
	return out
}

// handleScenarioSource serves one version of a scenario as it was uploaded.
//
//	@Summary		Fetch a stored scenario
//	@Description	The scenario document as uploaded, byte for byte.
//	@Tags			scenario
//	@Produce		plain
//	@Param			name	path		string	true	"Scenario name"
//	@Param			tag		path		string	true	"Version tag, or 'latest'"
//	@Success		200		{string}	string	"the scenario document"
//	@Failure		404		{string}	string	"no scenario of that name and tag"
//	@Failure		501		{string}	string	"this store holds no scenarios in the content store"
//	@Failure		503		{string}	string	"the store does not answer: retry"
//	@Router			/scenarios/{name}/{tag} [get]
func (s *Server) handleScenarioSource(w http.ResponseWriter, r *http.Request) {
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
	w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(content)
}

// scenarioReadStatus is 404 for a name or tag the store does not hold, and the
// retry status for a store that does not answer.
func scenarioReadStatus(err error) int {
	if errors.Is(err, manager.ErrNotFound) || errors.Is(err, registry.ErrNotFound) {
		return http.StatusNotFound
	}
	return errorStatus(err, http.StatusInternalServerError)
}
