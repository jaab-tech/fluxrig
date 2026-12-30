// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/manager"
	"github.com/jaab-tech/fluxrig/pkg/record"
	"github.com/jaab-tech/fluxrig/pkg/registry"
)

// ScenarioUploaded is the answer to a scenario upload: where the content store
// filed the scenario.
type ScenarioUploaded struct {
	Name string `json:"name" example:"payment-switch"`
	Tag  string `json:"tag" example:"v1.0.0"`
	Hash string `json:"hash" example:"5dd8f432c33bc7a61f4cd49c8933e34a94f5586f60b878e99cdb51314ef6eacb"`
	URN  string `json:"urn" example:"payment-switch:v1.0.0"`
}

// handleScenarioUpload files a scenario in the content store under name:tag, as
// an upload files a spec. The bytes are immutable: the same content again is a
// no-op, and a tag that names other bytes is refused. A scenario is not
// activated here: activation names the URN and is a separate step.
//
//	@Summary		Upload a scenario into the content store
//	@Description	Validates the scenario and its gear configs, then files it under name:tag. The scenario declares its meta.name and meta.version; the query parameters override them. The name is normalised as the registry names a scenario: a character outside letters, digits, "-" and "_" becomes "_" (so "Getting Started" is filed as "Getting_Started"). A tag that already names other content is refused: change the version. In a cluster the upload goes to the lease holder, which files it in the shared store. A store that holds no scenarios answers 501.
//	@Tags			scenario
//	@Accept			application/yaml
//	@Produce		json
//	@Param			name	query		string	false	"Name to file under. Overrides meta.name."
//	@Param			tag		query		string	false	"Version tag (e.g. v1.0.0). Overrides meta.version."
//	@Param			body	body		string	true	"The scenario document, as YAML"
//	@Success		201		{object}	ScenarioUploaded
//	@Failure		400		{string}	string	"the scenario does not validate"
//	@Failure		409		{string}	string	"name:tag already names other content"
//	@Failure		413		{string}	string	"larger than mixer.max_payload_size"
//	@Failure		501		{string}	string	"this store holds no scenarios in the content store"
//	@Failure		503		{string}	string	"no spec store, or the store is unavailable: retry"
//	@Router			/scenarios [post]
func (s *Server) handleScenarioUpload(w http.ResponseWriter, r *http.Request) {
	if s.specs == nil {
		http.Error(w, "no content store is configured", http.StatusServiceUnavailable)
		return
	}
	importer, ok := s.specs.(manager.ScenarioContentImporter)
	if !ok {
		http.Error(w, "this store holds no scenarios in the content store", http.StatusNotImplemented)
		return
	}
	// A scenario reaches the Racks inside a payload, so it is bounded the same way.
	limit := int64(s.cfg.Mixer.MaxPayloadSize)
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	content, err := io.ReadAll(r.Body)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, fmt.Sprintf("the scenario is larger than mixer.max_payload_size (%d bytes)", limit), http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "read error: "+err.Error(), http.StatusBadRequest)
		return
	}
	if err = validateScenarioDocument(s, content); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	name := strings.TrimSpace(r.URL.Query().Get("name"))
	if name == "" {
		name = manager.ParseHeader(content).Name
	}
	// The name is a token of a NATS subject, as the registry names a scenario:
	// "Getting Started" is filed as Getting_Started, the same name everywhere.
	if name != "" {
		name = fluxmsg.SubjectToken(name)
	}
	tag := strings.TrimSpace(r.URL.Query().Get("tag"))

	hash, finalName, finalTag, err := importer.ImportScenarioContent(r.Context(), content, name, tag)
	if err != nil {
		status := http.StatusBadRequest
		switch {
		case errors.Is(err, manager.ErrVersionExists):
			status = http.StatusConflict
		case errors.Is(err, manager.ErrTooLarge):
			status = http.StatusRequestEntityTooLarge
		case retryable(err):
			status = http.StatusServiceUnavailable
		}
		s.writeError(w, err, err.Error(), status)
		return
	}
	urn := finalName + ":" + finalTag
	s.emit(r.Context(), record.Event{Action: "scenario.upload", Object: urn})

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(ScenarioUploaded{Name: finalName, Tag: finalTag, Hash: hash, URN: urn})
}

// validateScenarioDocument checks what the import checks before it stores a
// scenario: the YAML, the scenario itself, and every gear config against the
// manifest of its gear, so a misspelt option is refused now and not on a Rack.
func validateScenarioDocument(s *Server, content []byte) error {
	var sc registry.Scenario
	if err := yaml.Unmarshal(content, &sc); err != nil {
		return fmt.Errorf("yaml parse error: %w", err)
	}
	if err := sc.Validate(); err != nil {
		return fmt.Errorf("validation failed: %w", err)
	}
	if err := s.checkScenarioTaps(&sc); err != nil {
		return fmt.Errorf("validation failed: %w", err)
	}
	if err := s.validateGearConfigs(content); err != nil {
		return fmt.Errorf("invalid gear config: %w", err)
	}
	return nil
}
