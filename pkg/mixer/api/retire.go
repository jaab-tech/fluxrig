// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/manager"
	"github.com/jaab-tech/fluxrig/pkg/record"
)

// RetireRequest is the optional body of a retire: why the version is withdrawn.
type RetireRequest struct {
	Reason string `json:"reason,omitempty" example:"sends DE 39 as 05 on approvals"`
}

// RetireResponse is the version after the change. Retired is absent after a
// restore.
type RetireResponse struct {
	Kind    string              `json:"kind" example:"scenario"`
	Name    string              `json:"name" example:"payment-switch"`
	Tag     string              `json:"tag" example:"v1.2.0"`
	URN     string              `json:"urn" example:"payment-switch:v1.2.0"`
	Retired *manager.Retirement `json:"retired,omitempty"`
}

// maxRetireReason bounds the reason of a retire, in characters. It is a note
// for the next reader of the listing, not a document.
const maxRetireReason = 500

// errRetiredVersion refuses the activation of a version an operator retired.
var errRetiredVersion = errors.New("the version is retired")

// handleScenarioRetire godoc
//
//	@Summary		Retire a version of a scenario
//	@Description	Marks one version of a stored scenario retired. Its bytes stay in the store and it stays in the listings, with the mark, but it cannot be activated until it is restored. The version the Mixer runs cannot be retired: activate another first. "latest" still resolves to the highest version, retired or not.
//	@Tags			scenario
//	@Accept			json
//	@Produce		json
//	@Param			name	path		string			true	"Scenario name"
//	@Param			tag		path		string			true	"Version tag"
//	@Param			body	body		RetireRequest	false	"Why the version is retired"
//	@Success		200		{object}	RetireResponse
//	@Failure		400		{string}	string	"the body does not decode, or the reason is too long"
//	@Failure		404		{string}	string	"no scenario of that name and tag"
//	@Failure		409		{string}	string	"the version is the active scenario"
//	@Failure		501		{string}	string	"this store does not retire versions"
//	@Failure		503		{string}	string	"the store does not answer, or no Mixer holds the write lease: retry"
//	@Router			/scenarios/{name}/{tag}/retire [post]
func (s *Server) handleScenarioRetire(w http.ResponseWriter, r *http.Request) {
	s.handleRetire(w, r, manager.KindScenario, true)
}

// handleScenarioRestore godoc
//
//	@Summary		Restore a retired version of a scenario
//	@Description	Removes the retired mark from one version of a stored scenario, so it can be activated again.
//	@Tags			scenario
//	@Produce		json
//	@Param			name	path		string	true	"Scenario name"
//	@Param			tag		path		string	true	"Version tag"
//	@Success		200		{object}	RetireResponse
//	@Failure		404		{string}	string	"no scenario of that name and tag"
//	@Failure		501		{string}	string	"this store does not retire versions"
//	@Failure		503		{string}	string	"the store does not answer, or no Mixer holds the write lease: retry"
//	@Router			/scenarios/{name}/{tag}/retire [delete]
func (s *Server) handleScenarioRestore(w http.ResponseWriter, r *http.Request) {
	s.handleRetire(w, r, manager.KindScenario, false)
}

// handleSpecRetire godoc
//
//	@Summary		Retire a version of a spec
//	@Description	Marks one version of a stored spec retired. Its bytes stay in the store, so a scenario that names the version still resolves it; the mark tells the reader of the listing not to use it in new work. "latest" still resolves to the highest version, retired or not.
//	@Tags			specs
//	@Accept			json
//	@Produce		json
//	@Param			name	path		string			true	"Spec name"
//	@Param			tag		path		string			true	"Version tag"
//	@Param			body	body		RetireRequest	false	"Why the version is retired"
//	@Success		200		{object}	RetireResponse
//	@Failure		400		{string}	string	"the body does not decode, or the reason is too long"
//	@Failure		404		{string}	string	"no spec of that name and tag"
//	@Failure		501		{string}	string	"this store does not retire versions"
//	@Failure		503		{string}	string	"the store does not answer, or no Mixer holds the write lease: retry"
//	@Router			/specs/{name}/{tag}/retire [post]
func (s *Server) handleSpecRetire(w http.ResponseWriter, r *http.Request) {
	s.handleRetire(w, r, manager.KindSpec, true)
}

// handleSpecRestore godoc
//
//	@Summary		Restore a retired version of a spec
//	@Description	Removes the retired mark from one version of a stored spec.
//	@Tags			specs
//	@Produce		json
//	@Param			name	path		string	true	"Spec name"
//	@Param			tag		path		string	true	"Version tag"
//	@Success		200		{object}	RetireResponse
//	@Failure		404		{string}	string	"no spec of that name and tag"
//	@Failure		501		{string}	string	"this store does not retire versions"
//	@Failure		503		{string}	string	"the store does not answer, or no Mixer holds the write lease: retry"
//	@Router			/specs/{name}/{tag}/retire [delete]
func (s *Server) handleSpecRestore(w http.ResponseWriter, r *http.Request) {
	s.handleRetire(w, r, manager.KindSpec, false)
}

// handleRetire sets or removes the retired mark of one version and records it.
func (s *Server) handleRetire(w http.ResponseWriter, r *http.Request, kind manager.Kind, retire bool) {
	if s.specs == nil {
		http.Error(w, "no content store is configured", http.StatusServiceUnavailable)
		return
	}
	retirer, ok := s.specs.(manager.Retirer)
	if !ok {
		http.Error(w, "this store does not retire versions", http.StatusNotImplemented)
		return
	}
	ctx := r.Context()
	name, tag := r.PathValue("name"), r.PathValue("tag")
	if kind == manager.KindScenario {
		name = fluxmsg.SubjectToken(name)
	}
	if name == "" || tag == "" || tag == "latest" {
		http.Error(w, "a retire names one version: name and tag, not latest", http.StatusBadRequest)
		return
	}
	urn := name + ":" + tag

	var mark *manager.Retirement
	if retire {
		var body RetireRequest
		raw, err := io.ReadAll(io.LimitReader(r.Body, 8<<10))
		if err != nil {
			http.Error(w, "the body could not be read", http.StatusBadRequest)
			return
		}
		if len(strings.TrimSpace(string(raw))) > 0 {
			if err := json.Unmarshal(raw, &body); err != nil {
				http.Error(w, fmt.Sprintf("the body does not decode: %v", err), http.StatusBadRequest)
				return
			}
		}
		body.Reason = strings.TrimSpace(body.Reason)
		if utf8.RuneCountInString(body.Reason) > maxRetireReason {
			http.Error(w, fmt.Sprintf("the reason is longer than %d characters", maxRetireReason), http.StatusBadRequest)
			return
		}
		if kind == manager.KindScenario && s.isActiveVersion(name, tag) {
			http.Error(w, fmt.Sprintf("%s is the active scenario: activate another version before retiring it", urn), http.StatusConflict)
			return
		}
		mark = &manager.Retirement{At: time.Now().UTC().Truncate(time.Second), By: actorOf(ctx), Reason: body.Reason}
	}

	action := string(kind) + ".restore"
	attrs := map[string]string{"urn": urn}
	if retire {
		action = string(kind) + ".retire"
		if mark.Reason != "" {
			attrs["reason"] = mark.Reason
		}
	}
	if err := retirer.SetRetired(ctx, kind, name, tag, mark); err != nil {
		s.writeError(w, err, err.Error(), scenarioReadStatus(err))
		return
	}
	s.emit(ctx, record.Event{Action: action, Object: urn, Attrs: attrs})
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(RetireResponse{Kind: string(kind), Name: name, Tag: tag, URN: urn, Retired: mark})
}

// isActiveVersion reports whether name:tag is the scenario the Mixer runs, by
// the rule markActive uses.
func (s *Server) isActiveVersion(name, tag string) bool {
	list := s.markActive([]ScenarioSummary{{Name: name, Tag: tag}})
	return list[0].Active
}

// retiredVersion returns the mark of one version, or nil when it carries none
// or the store does not say.
func (s *Server) retiredVersion(ctx context.Context, kind manager.Kind, name, tag string) *manager.Retirement {
	items, err := s.specs.History(ctx, kind, name)
	if err != nil {
		return nil
	}
	for _, it := range items {
		if it.Tag == tag {
			return it.Retired
		}
	}
	return nil
}
