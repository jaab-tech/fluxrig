// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/manager"
)

// The listing names every version of every scenario, newest first, and marks the
// one the Mixer runs.
func TestListTheScenariosAndMarkTheActiveOne(t *testing.T) {
	s, _ := scenarioServer(t, 2*1024*1024)
	s.scenarioCtrl = &MockScenarioController{Name: "Getting Started", Version: "v1.0.0"}
	h := s.Handler()
	body := example(t, "scenarios/getting_started.yaml")
	require.Equal(t, http.StatusCreated, uploadScenario(t, h, "", body).Code)
	changed := bytes.Replace(body, []byte("a complete message flow"), []byte("a changed message flow"), 1)
	require.Equal(t, http.StatusCreated, uploadScenario(t, h, "?tag=v1.1.0", changed).Code)
	other := bytes.Replace(body, []byte("name: Getting Started"), []byte("name: Another"), 1)
	require.Equal(t, http.StatusCreated, uploadScenario(t, h, "", other).Code)

	rec := readScenario(t, h, "/api/v1/scenarios")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var list []ScenarioSummary
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &list))
	var got []string
	active := 0
	for _, it := range list {
		got = append(got, it.URN)
		if it.Active {
			active++
			require.Equal(t, "Getting_Started:v1.0.0", it.URN)
		}
		require.Len(t, it.Hash, 64)
	}
	require.Equal(t, []string{"Another:v1.0.0", "Getting_Started:v1.1.0", "Getting_Started:v1.0.0"}, got)
	require.Equal(t, 1, active, "exactly one version is active")

	// The history of one scenario marks it too.
	hist := readScenario(t, h, "/api/v1/scenarios/Getting_Started")
	require.Equal(t, http.StatusOK, hist.Code)
	require.Contains(t, hist.Body.String(), `"active":true`)
}

func TestListTheScenariosWhenNoneIsActive(t *testing.T) {
	s, _ := scenarioServer(t, 2*1024*1024)
	s.scenarioCtrl = &MockScenarioController{Name: "none", Version: "none"}
	h := s.Handler()
	require.Equal(t, http.StatusCreated, uploadScenario(t, h, "", example(t, "scenarios/getting_started.yaml")).Code)
	rec := readScenario(t, h, "/api/v1/scenarios")
	require.Equal(t, http.StatusOK, rec.Code)
	require.NotContains(t, rec.Body.String(), `"active"`)
}

func TestListTheScenariosWithNoneStored(t *testing.T) {
	s, _ := scenarioServer(t, 2*1024*1024)
	rec := readScenario(t, s.Handler(), "/api/v1/scenarios")
	require.Equal(t, http.StatusOK, rec.Code)
	require.JSONEq(t, `[]`, rec.Body.String(), "an empty store is an empty list, not null")
}

func TestListRefusedWhereTheStoreHoldsNoScenarios(t *testing.T) {
	mgr, err := manager.NewManager(t.TempDir())
	require.NoError(t, err)
	s, _ := scenarioServer(t, 2*1024*1024)
	shared := struct{ manager.Manager }{mgr}
	require.Equal(t, http.StatusNotImplemented, readScenario(t, s.WithSpecStore(shared).Handler(), "/api/v1/scenarios").Code)
}
