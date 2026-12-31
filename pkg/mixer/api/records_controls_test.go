// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/record"
	"github.com/jaab-tech/fluxrig/pkg/registry"
	"github.com/jaab-tech/fluxrig/pkg/viz/calm"
)

func evaluateControls(t *testing.T, s *Server) (map[string]calm.Evaluation, RecordsControlsResponse) {
	t.Helper()
	rec := httptest.NewRecorder()
	s.handleRecordsControls(rec, httptest.NewRequest(http.MethodPost, "/api/v1/records/controls", nil))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var out RecordsControlsResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &out))
	byID := map[string]calm.Evaluation{}
	for _, ev := range out.Evaluations {
		byID[ev.Data.Control.ControlID] = ev
	}
	return byID, out
}

// The evaluation names a control and a node that the CALM document of the
// active scenario has, says whether the trail verifies, and is itself recorded.
func TestRecordsControlsEvaluateTheTrailOfTheActiveScenario(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	pub := hex.EncodeToString(priv.Public().(ed25519.PublicKey))
	seal, err := record.BuildSeal(1, record.ZeroHash,
		[]record.Entry{{Subject: "flux.record.mixer", Seq: 1, Time: time.Now(), Data: []byte(`{"x":1}`)}},
		nil, 1, 1, priv)
	require.NoError(t, err)
	s, done := recordAPIServer(t, []string{pub}, []record.Seal{seal})
	defer done()
	events := &capturePub{}
	s.records = &record.Emitter{Pub: events, Subject: "flux.record.mixer"}

	none := httptest.NewRecorder()
	s.handleRecordsControls(none, httptest.NewRequest(http.MethodPost, "/api/v1/records/controls", nil))
	require.Equal(t, http.StatusNotFound, none.Code, "with no scenario there is no architecture")
	require.Empty(t, events.events)

	s.scenarioCtrl = &MockScenarioController{ActiveScenario: &registry.Scenario{
		Meta:  registry.ScenarioMeta{Name: "Payment Switch", Version: "1.2.0"},
		Racks: []registry.RackTarget{{Name: "r"}},
	}}
	evs, out := evaluateControls(t, s)
	require.Len(t, events.events, 2)
	require.Equal(t, "record.controls", events.events[0].Action)
	require.Equal(t, "ok", events.events[1].Outcome)

	doc := httptest.NewRecorder()
	s.handleTopologyCalm(doc, httptest.NewRequest(http.MethodGet, "/api/v1/topology/calm", nil))
	require.Equal(t, http.StatusOK, doc.Code)
	var arch calm.Architecture
	require.NoError(t, json.Unmarshal(doc.Body.Bytes(), &arch))
	var mixer calm.Node
	for _, n := range arch.Nodes {
		if len(n.Controls) > 0 {
			mixer = n
		}
	}
	require.Equal(t, out.Controls, mixer.Controls)
	for id, ev := range evs {
		require.Contains(t, mixer.Controls, ev.Data.Control.UniqueID, id)
		require.Equal(t, []string{mixer.UniqueID}, ev.AppliesTo, id)
		require.Equal(t, []string{"/api/v1/scenarios/Payment_Switch/v1.2.0/calm"}, ev.Target, id)
	}
	require.Equal(t, "integrity", evs["CCC.Core.CN09"].Data.Passed[0].Check)

	s.cfg.API.PublicURL = "https://mixer.example.com/"
	evs, _ = evaluateControls(t, s)
	require.Equal(t, []string{"https://mixer.example.com/api/v1/scenarios/Payment_Switch/v1.2.0/calm"}, evs["CCC.Core.CN09"].Target)
}

// A trail that does not verify is a result of the evaluation, with its cause.
// The trail records the evaluation as failed.
func TestRecordsControlsReportATrailThatDoesNotVerify(t *testing.T) {
	_, signer, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	_, trusted, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	seal, err := record.BuildSeal(1, record.ZeroHash,
		[]record.Entry{{Subject: "flux.record.mixer", Seq: 1, Time: time.Now(), Data: []byte(`{"x":1}`)}},
		nil, 1, 1, signer)
	require.NoError(t, err)
	s, done := recordAPIServer(t, []string{hex.EncodeToString(trusted.Public().(ed25519.PublicKey))}, []record.Seal{seal})
	defer done()
	events := &capturePub{}
	s.records = &record.Emitter{Pub: events, Subject: "flux.record.mixer"}
	s.recordMetrics = &record.Metrics{}
	s.scenarioCtrl = &MockScenarioController{ActiveScenario: &registry.Scenario{
		Meta: registry.ScenarioMeta{Name: "x", Version: "1.0.0"}, Racks: []registry.RackTarget{{Name: "r"}},
	}}
	evs, _ := evaluateControls(t, s)
	require.Equal(t, "integrity", evs["CCC.Core.CN09"].Data.Findings[0].Check)
	require.NotEmpty(t, evs["CCC.Core.CN09"].Data.Findings[0].Cause)
	require.NotEqual(t, "ok", events.events[1].Outcome)
}

// With the trail off there is nothing to evaluate, and the CALM document of the
// scenario says nothing about controls.
func TestNoControlsWithTheTrailOff(t *testing.T) {
	s := &Server{scenarioCtrl: &MockScenarioController{ActiveScenario: &registry.Scenario{
		Meta: registry.ScenarioMeta{Name: "x", Version: "1.0.0"}, Racks: []registry.RackTarget{{Name: "r"}},
	}}}
	rec := httptest.NewRecorder()
	s.handleRecordsControls(rec, httptest.NewRequest(http.MethodPost, "/api/v1/records/controls", nil))
	require.Equal(t, http.StatusNotImplemented, rec.Code)
	doc := httptest.NewRecorder()
	s.handleTopologyCalm(doc, httptest.NewRequest(http.MethodGet, "/api/v1/topology/calm", nil))
	require.Equal(t, http.StatusOK, doc.Code)
	require.NotContains(t, doc.Body.String(), `"controls"`)
}
