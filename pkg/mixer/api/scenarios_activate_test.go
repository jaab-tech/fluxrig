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
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/controller"
	"github.com/jaab-tech/fluxrig/pkg/manager"
)

func activateScenario(t *testing.T, h http.Handler, path string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/scenarios/"+path+"/activate", nil)
	req.Header.Set("Authorization", "Bearer "+uploadToken)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// The activation runs the stored bytes, names the URN and the hash of those
// bytes, and "latest" is recorded as the version it resolved to.
func TestActivateAStoredScenario(t *testing.T) {
	s, _ := scenarioServer(t, 2*1024*1024)
	var activated []string
	s.scenarioCtrl = &MockScenarioController{
		// The registry names the scenario by its document, as an import does.
		ImportFunc: func(context.Context, []byte, bool) (string, error) { return "Getting_Started", nil },
		ActivateFunc: func(_ context.Context, name string) error {
			activated = append(activated, name)
			return nil
		},
	}
	h := s.Handler()
	body := example(t, "scenarios/getting_started.yaml")
	require.Equal(t, http.StatusCreated, uploadScenario(t, h, "", body).Code)

	sum := sha256.Sum256(body)
	want := hex.EncodeToString(sum[:])
	for _, tag := range []string{"v1.0.0", "latest"} {
		rec := activateScenario(t, h, "Getting_Started/"+tag)
		require.Equal(t, http.StatusOK, rec.Code, tag+": "+rec.Body.String())
		var got ScenarioActivated
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
		require.Equal(t, "active", got.Status)
		require.Equal(t, "Getting_Started:v1.0.0", got.URN, tag+": the URN names the version, not the alias")
		require.Equal(t, want, got.Hash)
	}
	require.Equal(t, []string{"Getting_Started", "Getting_Started"}, activated)
}

func TestActivateNotFound(t *testing.T) {
	s, _ := scenarioServer(t, 2*1024*1024)
	s.scenarioCtrl = &MockScenarioController{}
	h := s.Handler()
	require.Equal(t, http.StatusCreated, uploadScenario(t, h, "", example(t, "scenarios/getting_started.yaml")).Code)
	require.Equal(t, http.StatusNotFound, activateScenario(t, h, "nothing/v1.0.0").Code)
	require.Equal(t, http.StatusNotFound, activateScenario(t, h, "Getting_Started/v9.9.9").Code)
}

// A gear deployed to a name that is not an active Rack is refused as on an
// import, and the answer says the stored scenario was not activated.
func TestActivateRefusedWhenADeployTargetIsUnknown(t *testing.T) {
	s, _ := scenarioServer(t, 2*1024*1024)
	s.scenarioCtrl = &MockScenarioController{
		ActivateFunc: func(context.Context, string) error {
			return fmt.Errorf("gear g deploys to %w 'rack-1'", controller.ErrUnknownDeployTarget)
		},
	}
	h := s.Handler()
	require.Equal(t, http.StatusCreated, uploadScenario(t, h, "", example(t, "scenarios/getting_started.yaml")).Code)
	rec := activateScenario(t, h, "Getting_Started/v1.0.0")
	require.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
	require.Contains(t, rec.Body.String(), "Stored but activation failed")
}

func TestActivateAcceptedWhenNoRackIsReachable(t *testing.T) {
	s, _ := scenarioServer(t, 2*1024*1024)
	s.scenarioCtrl = &MockScenarioController{
		ActivateFunc: func(_ context.Context, name string) error {
			return fmt.Errorf("scenario %q is active but was not delivered: %w", name, controller.ErrNoRackReached)
		},
	}
	h := s.Handler()
	require.Equal(t, http.StatusCreated, uploadScenario(t, h, "", example(t, "scenarios/getting_started.yaml")).Code)
	rec := activateScenario(t, h, "Getting_Started/v1.0.0")
	require.Equal(t, http.StatusAccepted, rec.Code, rec.Body.String())
	require.Contains(t, rec.Body.String(), "Stored and active, but not yet delivered")
}

func TestActivateRefusedWhereTheStoreHoldsNoScenarios(t *testing.T) {
	mgr, err := manager.NewManager(t.TempDir())
	require.NoError(t, err)
	s, _ := scenarioServer(t, 2*1024*1024)
	s.scenarioCtrl = &MockScenarioController{}
	shared := struct{ manager.Manager }{mgr}
	h := s.WithSpecStore(shared).Handler()
	require.Equal(t, http.StatusNotImplemented, activateScenario(t, h, "x/v1.0.0").Code)
}
