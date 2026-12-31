// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/jaab-tech/fluxrig/pkg/config"
	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/record"
	"github.com/jaab-tech/fluxrig/pkg/record/controls"
	"github.com/jaab-tech/fluxrig/pkg/registry"
	"github.com/jaab-tech/fluxrig/pkg/version"
	"github.com/jaab-tech/fluxrig/pkg/viz/calm"
	"github.com/jaab-tech/fluxrig/pkg/viz/topology"
)

// RecordsControlsResponse is the evaluation of the controls of the audit trail.
type RecordsControlsResponse struct {
	// Evaluations are CALM control evaluation decorators, one for each control
	// that fluxrig is responsible for, in the order of the catalogs.
	Evaluations []calm.Evaluation `json:"evaluations"`
	// Controls are the controls of the Mixer in its CALM document, by key. One
	// whose responsibility is the operator has no evaluation.
	Controls map[string]calm.Control `json:"controls"`
}

// handleRecordsControls evaluates the controls of the audit trail.
//
//	@Summary		Evaluate the controls of the audit trail
//	@Description	Verifies the trail as POST /records/verify does, and evaluates the controls of the FINOS Common Cloud Controls (CCC.Logging and CCC.Core, v2026.11) that concern it. Each evaluation is a CALM control evaluation decorator that targets the CALM document of the active scenario. The status is met, not-met or not-applicable: a control that is met in part is not-met, with a finding for each check that failed and the checks that passed. A control of the operator has no evaluation. A trail that does not verify is a finding, not an error. The evaluation is recorded in the trail.
//	@Tags			records
//	@Produce		json
//	@Success		200	{object}	RecordsControlsResponse
//	@Failure		404	{string}	string	"no scenario is active, so there is no architecture to evaluate"
//	@Failure		501	{string}	string	"the audit trail is off"
//	@Failure		503	{string}	string	"the attempt could not be recorded"
//	@Router			/records/controls [post]
func (s *Server) handleRecordsControls(w http.ResponseWriter, r *http.Request) {
	if s.trail == nil {
		http.Error(w, "the audit trail is off", http.StatusNotImplemented)
		return
	}
	var active *registry.Scenario
	if s.scenarioCtrl != nil {
		active = s.scenarioCtrl.GetActiveScenario()
	}
	if active == nil {
		http.Error(w, "no scenario is active, so there is no architecture to evaluate", http.StatusNotFound)
		return
	}
	node, err := s.mixerNode(active)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if s.recordMetrics != nil {
		s.recordMetrics.VerifyAttempt()
	}
	finish, err := s.auditRead(r.Context(), "record.controls", record.Filter{}, 0)
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	state := controls.State{Sink: s.recordSinkKind()}
	verified, err := s.verifyTrail(r)
	finish(readResult(err))
	switch {
	case err == nil:
		state.Seals, state.SinkChecked = verified.Seals, verified.SinkHeadIndex > 0
	case !errors.Is(err, errNoSeals):
		state.ChainError = err.Error()
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(RecordsControlsResponse{
		Evaluations: controls.Evaluate(state, s.scenarioAddress(active), node, version.Version, time.Now()),
		Controls:    controls.ForMixer(state.Sink),
	})
}

// mixerNode is the unique-id of the Mixer in the CALM document of a scenario.
func (s *Server) mixerNode(sc *registry.Scenario) (string, error) {
	content, err := yaml.Marshal(sc)
	if err != nil {
		return "", err
	}
	parsed, _, err := topology.ParseScenario(content)
	if err != nil {
		return "", err
	}
	arch, _, err := calm.Generate(parsed, s.gearManifests())
	if err != nil {
		return "", err
	}
	if id := arch.MixerID(); id != "" {
		return id, nil
	}
	return "", errors.New("the CALM document of the active scenario has no Mixer")
}

// scenarioAddress is where the CALM document of this version of a scenario is
// served: a path, or a URL with api.public_url.
func (s *Server) scenarioAddress(sc *registry.Scenario) string {
	tag := "v" + strings.TrimPrefix(sc.Meta.Version, "v")
	path := "/api/v1/scenarios/" + url.PathEscape(fluxmsg.SubjectToken(sc.Meta.Name)) + "/" + url.PathEscape(tag) + "/calm"
	if s.cfg != nil && s.cfg.API.PublicURL != "" {
		return strings.TrimRight(s.cfg.API.PublicURL, "/") + path
	}
	return path
}

// recordSinkKind says where the copy of the trail goes.
func (s *Server) recordSinkKind() string {
	if s.cfg == nil || s.cfg.Record.Sink != "storage" {
		return controls.SinkNone
	}
	switch s.cfg.Observability.Storage.Type {
	case config.StorageS3:
		return controls.SinkS3
	case config.StorageNATS:
		return controls.SinkNATS
	case config.StorageOTLP:
		return controls.SinkOTLP
	default:
		return controls.SinkLocal
	}
}
