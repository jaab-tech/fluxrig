// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/manager"
	"github.com/jaab-tech/fluxrig/pkg/viz/calm"
)

func readScenario(t *testing.T, h http.Handler, path string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.Header.Set("Authorization", "Bearer "+uploadToken)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// What is uploaded is what comes back: the history names the version and its
// hash, and the document is byte for byte the upload, under the tag and under
// "latest".
func TestScenarioReadBackWhatWasUploaded(t *testing.T) {
	s, _ := scenarioServer(t, 2*1024*1024)
	h := s.Handler()
	body := example(t, "scenarios/getting_started.yaml")
	up := uploadScenario(t, h, "", body)
	require.Equal(t, http.StatusCreated, up.Code, up.Body.String())
	var got ScenarioUploaded
	require.NoError(t, json.Unmarshal(up.Body.Bytes(), &got))

	hist := readScenario(t, h, "/api/v1/scenarios/Getting_Started")
	require.Equal(t, http.StatusOK, hist.Code, hist.Body.String())
	require.Contains(t, hist.Body.String(), `"tag":"v1.0.0"`)
	require.Contains(t, hist.Body.String(), got.Hash)

	for _, tag := range []string{"v1.0.0", "latest"} {
		doc := readScenario(t, h, "/api/v1/scenarios/Getting_Started/"+tag)
		require.Equal(t, http.StatusOK, doc.Code, tag+": "+doc.Body.String())
		require.Equal(t, string(body), doc.Body.String(), tag+": the document must be the upload, byte for byte")
	}
}

// The name is normalised on the way in too, so the name a user types finds
// the scenario the upload filed.
func TestScenarioReadNormalisesTheName(t *testing.T) {
	s, _ := scenarioServer(t, 2*1024*1024)
	h := s.Handler()
	require.Equal(t, http.StatusCreated, uploadScenario(t, h, "", example(t, "scenarios/getting_started.yaml")).Code)
	rec := readScenario(t, h, "/api/v1/scenarios/Getting%20Started")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
}

func TestScenarioReadNotFound(t *testing.T) {
	s, _ := scenarioServer(t, 2*1024*1024)
	h := s.Handler()
	require.Equal(t, http.StatusCreated, uploadScenario(t, h, "", example(t, "scenarios/getting_started.yaml")).Code)
	require.Equal(t, http.StatusNotFound, readScenario(t, h, "/api/v1/scenarios/nothing-here").Code)
	require.Equal(t, http.StatusNotFound, readScenario(t, h, "/api/v1/scenarios/Getting_Started/v9.9.9").Code)
}

// A store that holds no scenarios cannot answer for one either.
func TestScenarioReadRefusedWhereTheStoreHoldsNoScenarios(t *testing.T) {
	mgr, err := manager.NewManager(t.TempDir())
	require.NoError(t, err)
	s, _ := scenarioServer(t, 2*1024*1024)
	shared := struct{ manager.Manager }{mgr}
	h := s.WithSpecStore(shared).Handler()
	require.Equal(t, http.StatusNotImplemented, readScenario(t, h, "/api/v1/scenarios/x/v1.0.0").Code)
}

// A stored version is drawn whether it runs or not: nothing is active on this
// server, and the two-region switch still comes back as its Racks, its gears
// and the Mixer, under its tag and under "latest".
func TestScenarioCalmDescribesAStoredVersionThatIsNotActive(t *testing.T) {
	s, _ := scenarioServer(t, 2*1024*1024)
	h := s.Handler()
	up := uploadScenario(t, h, "", example(t, "scenarios/payment_switch_two_regions.yaml"))
	require.Equal(t, http.StatusCreated, up.Code, up.Body.String())

	for _, tag := range []string{"v1.0.0", "latest"} {
		rec := readScenario(t, h, "/api/v1/scenarios/payment_switch_two_regions/"+tag+"/calm")
		require.Equal(t, http.StatusOK, rec.Code, tag+": "+rec.Body.String())
		require.Equal(t, "application/json", rec.Header().Get("Content-Type"))

		var a calm.Architecture
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &a))
		require.Equal(t, "payment_switch_two_regions", a.Name)
		kinds := map[string]string{}
		for _, n := range a.Nodes {
			meta, _ := n.Metadata[calm.MetadataKey].(map[string]any)
			kinds[n.UniqueID], _ = meta["kind"].(string)
		}
		require.Equal(t, calm.KindRack, kinds["rack-east"], tag)
		require.Equal(t, calm.KindMixer, kinds["mixer"], tag)
	}
	active := readScenario(t, h, "/api/v1/topology/calm")
	require.NotEqual(t, http.StatusOK, active.Code, "nothing is active, so the version drawn above is not the active one")
}

func TestScenarioCalmNotFound(t *testing.T) {
	s, _ := scenarioServer(t, 2*1024*1024)
	h := s.Handler()
	require.Equal(t, http.StatusCreated, uploadScenario(t, h, "", example(t, "scenarios/getting_started.yaml")).Code)
	require.Equal(t, http.StatusNotFound, readScenario(t, h, "/api/v1/scenarios/nothing-here/v1.0.0/calm").Code)
	require.Equal(t, http.StatusNotFound, readScenario(t, h, "/api/v1/scenarios/Getting_Started/v9.9.9/calm").Code)
}

func TestScenarioCalmRefusedWhereTheStoreHoldsNoScenarios(t *testing.T) {
	mgr, err := manager.NewManager(t.TempDir())
	require.NoError(t, err)
	s, _ := scenarioServer(t, 2*1024*1024)
	shared := struct{ manager.Manager }{mgr}
	h := s.WithSpecStore(shared).Handler()
	require.Equal(t, http.StatusNotImplemented, readScenario(t, h, "/api/v1/scenarios/x/v1.0.0/calm").Code)
}
