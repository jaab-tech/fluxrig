// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/record"
)

func retireCall(t *testing.T, h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+uploadToken)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// A retired version stays listed with its mark, cannot be activated, and
// activates again once restored. Both changes are recorded.
func TestRetireAScenarioVersion(t *testing.T) {
	s, _ := scenarioServer(t, 2*1024*1024)
	s.scenarioCtrl = &MockScenarioController{Name: "other", Version: "v1.0.0"}
	events := &capturePub{}
	s.records = &record.Emitter{Pub: events, Subject: "flux.record.mixer"}
	h := s.Handler()
	require.Equal(t, http.StatusCreated, uploadScenario(t, h, "", example(t, "scenarios/getting_started.yaml")).Code)

	rec := retireCall(t, h, http.MethodPost, "/api/v1/scenarios/Getting_Started/v1.0.0/retire", `{"reason":"superseded"}`)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var got RetireResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
	require.NotNil(t, got.Retired)
	require.Equal(t, "superseded", got.Retired.Reason)
	require.Equal(t, "api", got.Retired.By)

	list := retireCall(t, h, http.MethodGet, "/api/v1/scenarios", "")
	var items []ScenarioSummary
	require.NoError(t, json.Unmarshal(list.Body.Bytes(), &items))
	require.Len(t, items, 1, "a retired version stays in the listing")
	require.NotNil(t, items[0].Retired)
	require.True(t, items[0].Latest, "retiring does not move latest")

	act := activateScenario(t, h, "Getting_Started/v1.0.0")
	require.Equal(t, http.StatusConflict, act.Code, act.Body.String())
	require.Contains(t, act.Body.String(), "retired")
	require.Equal(t, http.StatusConflict, activateScenario(t, h, "Getting_Started/latest").Code, "latest resolves to the retired version")

	require.Equal(t, http.StatusOK, retireCall(t, h, http.MethodDelete, "/api/v1/scenarios/Getting_Started/v1.0.0/retire", "").Code)
	require.Equal(t, http.StatusOK, activateScenario(t, h, "Getting_Started/v1.0.0").Code)

	var actions []string
	for _, ev := range events.events {
		actions = append(actions, ev.Action)
	}
	require.Equal(t, []string{"scenario.upload", "scenario.retire", "scenario.restore", "scenario.activate"}, actions,
		"the refused activations are not recorded as activations")
	require.Equal(t, "Getting_Started:v1.0.0", events.events[1].Object)
	require.Equal(t, "superseded", events.events[1].Attrs["reason"])
}

// The version the Mixer runs is refused: retiring it would mark as withdrawn
// what is running.
func TestRetireRefusesTheActiveScenario(t *testing.T) {
	s, _ := scenarioServer(t, 2*1024*1024)
	s.scenarioCtrl = &MockScenarioController{Name: "Getting_Started", Version: "1.0.0"}
	h := s.Handler()
	require.Equal(t, http.StatusCreated, uploadScenario(t, h, "", example(t, "scenarios/getting_started.yaml")).Code)

	rec := retireCall(t, h, http.MethodPost, "/api/v1/scenarios/Getting_Started/v1.0.0/retire", "")
	require.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
	require.Contains(t, rec.Body.String(), "active scenario")
}

func TestRetireRefusesWhatTheStoreDoesNotHold(t *testing.T) {
	s, _ := scenarioServer(t, 2*1024*1024)
	s.scenarioCtrl = &MockScenarioController{}
	h := s.Handler()
	require.Equal(t, http.StatusNotFound, retireCall(t, h, http.MethodPost, "/api/v1/scenarios/nothing/v1.0.0/retire", "").Code)
	require.Equal(t, http.StatusNotFound, retireCall(t, h, http.MethodPost, "/api/v1/specs/nothing/v1.0.0/retire", "").Code)
	require.Equal(t, http.StatusBadRequest, retireCall(t, h, http.MethodPost, "/api/v1/scenarios/nothing/latest/retire", "").Code)
	long := `{"reason":"` + strings.Repeat("x", maxRetireReason+1) + `"}`
	require.Equal(t, http.StatusBadRequest, retireCall(t, h, http.MethodPost, "/api/v1/scenarios/nothing/v1.0.0/retire", long).Code)
}

// A spec version is retired and restored the same way, and the mark reaches
// the spec listing.
func TestRetireASpecVersion(t *testing.T) {
	s, mgr := scenarioServer(t, 2*1024*1024)
	_, name, tag, err := mgr.ImportContent(t.Context(), []byte("spec:\n  id: acme\n  version: \"1.0.0\"\n  protocol: iso8583\n"), "", "")
	require.NoError(t, err)
	h := s.Handler()

	require.Equal(t, http.StatusOK, retireCall(t, h, http.MethodPost, "/api/v1/specs/"+name+"/"+tag+"/retire", "").Code)
	rec := retireCall(t, h, http.MethodGet, "/api/v1/specs/"+name, "")
	var items []SpecSummary
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &items))
	require.Len(t, items, 1)
	require.NotNil(t, items[0].Retired)

	require.Equal(t, http.StatusOK, retireCall(t, h, http.MethodDelete, "/api/v1/specs/"+name+"/"+tag+"/retire", "").Code)
	rec = retireCall(t, h, http.MethodGet, "/api/v1/specs/"+name, "")
	items = nil
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &items))
	require.Nil(t, items[0].Retired)
}
