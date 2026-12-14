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
