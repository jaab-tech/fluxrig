// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/manager"
)

// ScenarioActivated is the answer to an activation by URN: what became active,
// and the hash of the bytes that did.
type ScenarioActivated struct {
	Status string `json:"status" example:"active"`
	Name   string `json:"name" example:"payment-switch"`
	URN    string `json:"urn" example:"payment-switch:v1.0.0"`
	Hash   string `json:"hash" example:"5dd8f432c33bc7a61f4cd49c8933e34a94f5586f60b878e99cdb51314ef6eacb"`
}

// handleScenarioActivate activates a scenario of the content store by its URN.
// The document is read from the store and goes through the checks and the
// activation of an import. The audit record names the URN and the hash, so a
// run can be traced to the bytes that ran.
//
//	@Summary		Activate a stored scenario
//	@Description	Activates one version of a scenario in the content store, by its URN. The gear configs are checked as on an import. "latest" activates the highest version. The record of the activation names the URN and the hash of the bytes.
//	@Tags			scenario
//	@Produce		json
//	@Param			name	path		string	true	"Scenario name"
//	@Param			tag		path		string	true	"Version tag, or 'latest'"
//	@Success		200		{object}	ScenarioActivated
//	@Failure		202		{string}	string	"active, but not yet delivered: no target Rack was reachable"
//	@Failure		400		{string}	string	"the stored scenario does not validate"
//	@Failure		404		{string}	string	"no scenario of that name and tag"
//	@Failure		409		{string}	string	"the version is retired, or a gear deploys to a name that is not an active Rack"
//	@Failure		501		{string}	string	"this store holds no scenarios in the content store"
//	@Failure		503		{string}	string	"the store does not answer, or no Mixer holds the write lease: retry"
//	@Router			/scenarios/{name}/{tag}/activate [post]
func (s *Server) handleScenarioActivate(w http.ResponseWriter, r *http.Request) {
	if s.scenarioCtrl == nil {
		http.Error(w, "scenario controller not initialized", http.StatusServiceUnavailable)
		return
	}
	if s.specs == nil {
		http.Error(w, "no content store is configured", http.StatusServiceUnavailable)
		return
	}
	reader, ok := s.specs.(manager.ScenarioReader)
	if !ok {
		http.Error(w, "this store holds no scenarios in the content store", http.StatusNotImplemented)
		return
	}
	ctx := r.Context()
	name := fluxmsg.SubjectToken(r.PathValue("name"))
	tag, err := s.resolveScenarioTag(ctx, name, r.PathValue("tag"))
	if err != nil {
		s.writeError(w, err, err.Error(), scenarioReadStatus(err))
		return
	}
	if mark := s.retiredVersion(ctx, manager.KindScenario, name, tag); mark != nil {
		http.Error(w, fmt.Sprintf("Activation refused: %s:%s: %v on %s; restore it to activate it", name, tag, errRetiredVersion, mark.At.Format(time.RFC3339)), http.StatusConflict)
		return
	}
	content, err := reader.LoadScenario(ctx, name, tag)
	if err != nil {
		s.writeError(w, err, err.Error(), scenarioReadStatus(err))
		return
	}
	if err = s.validateGearConfigs(content); err != nil {
		http.Error(w, fmt.Sprintf("Activation refused: invalid gear config: %v", err), http.StatusBadRequest)
		return
	}
	registered, err := s.scenarioCtrl.Import(ctx, content, false)
	if err != nil {
		s.writeError(w, err, fmt.Sprintf("Activation refused: %v", err), errorStatus(err, http.StatusBadRequest))
		return
	}
	sum := sha256.Sum256(content)
	urn := name + ":" + tag
	attrs := map[string]string{"urn": urn, "hash": hex.EncodeToString(sum[:])}
	if s.activateScenario(w, r, registered, urn, attrs, "Stored") {
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(ScenarioActivated{Status: "active", Name: registered, URN: urn, Hash: attrs["hash"]})
}

// resolveScenarioTag turns "latest" into the highest version the store holds,
// so the URN the activation records names a version, not an alias.
func (s *Server) resolveScenarioTag(ctx context.Context, name, tag string) (string, error) {
	if tag != "latest" {
		return tag, nil
	}
	items, err := s.specs.History(ctx, manager.KindScenario, name)
	if err != nil {
		return "", err
	}
	for _, it := range items {
		if it.Latest {
			return it.Tag, nil
		}
	}
	return "", fmt.Errorf("no versions of scenario %q: %w", name, manager.ErrNotFound)
}
