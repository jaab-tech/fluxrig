// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/config"
	"github.com/jaab-tech/fluxrig/pkg/gears"
	"github.com/jaab-tech/fluxrig/pkg/manager"
)

// scenarioServer serves the upload with a content store and the gear manifests
// the validation reads.
func scenarioServer(t *testing.T, maxPayload int) (*Server, manager.Manager) {
	t.Helper()
	mgr, err := manager.NewManager(filepath.Join(t.TempDir(), "store"))
	require.NoError(t, err)
	cfg := &config.MixerConfig{}
	cfg.API.AuthToken = uploadToken
	cfg.Mixer.MaxPayloadSize = maxPayload
	s := &Server{cfg: cfg, gearFactory: gears.NewFactory()}
	return s.WithSpecStore(mgr), mgr
}

func uploadScenario(t *testing.T, h http.Handler, query string, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/scenarios"+query, bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+uploadToken)
	req.Header.Set("Content-Type", "application/yaml")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// A scenario uploaded is filed under the name and version it declares, and the
// same bytes again are the same artefact.
func TestUploadScenarioFilesItUnderItsDeclaredVersion(t *testing.T) {
	s, _ := scenarioServer(t, 2*1024*1024)
	h := s.Handler()
	body := example(t, "scenarios/getting_started.yaml")

	first := uploadScenario(t, h, "", body)
	require.Equal(t, http.StatusCreated, first.Code, first.Body.String())
	var got ScenarioUploaded
	require.NoError(t, json.Unmarshal(first.Body.Bytes(), &got))
	require.Equal(t, "Getting_Started:v1.0.0", got.URN, "the name is normalised as the registry names a scenario")
	require.Len(t, got.Hash, 64)

	again := uploadScenario(t, h, "", body)
	require.Equal(t, http.StatusCreated, again.Code, again.Body.String())
	var same ScenarioUploaded
	require.NoError(t, json.Unmarshal(again.Body.Bytes(), &same))
	require.Equal(t, got.Hash, same.Hash, "identical bytes must be one artefact")
}

// A tag that names other bytes is refused: the version identifies one set of
// bytes, or it identifies nothing.
func TestUploadScenarioRefusesAChangedVersion(t *testing.T) {
	s, _ := scenarioServer(t, 2*1024*1024)
	h := s.Handler()
	body := example(t, "scenarios/getting_started.yaml")
	require.Equal(t, http.StatusCreated, uploadScenario(t, h, "", body).Code)

	changed := bytes.Replace(body, []byte("a complete message flow"), []byte("a changed message flow"), 1)
	require.NotEqual(t, body, changed, "the fixture must change for this test to mean anything")
	rec := uploadScenario(t, h, "", changed)
	require.Equal(t, http.StatusConflict, rec.Code, rec.Body.String())
}

// The query parameters name the scenario when its document does not, or
// override it.
func TestUploadScenarioQueryNamesOverride(t *testing.T) {
	s, _ := scenarioServer(t, 2*1024*1024)
	rec := uploadScenario(t, s.Handler(), "?name=payments&tag=v2.0.0", example(t, "scenarios/getting_started.yaml"))
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	require.Contains(t, rec.Body.String(), `"urn":"payments:v2.0.0"`)
}

func TestUploadScenarioRefusesWhatDoesNotValidate(t *testing.T) {
	s, _ := scenarioServer(t, 2*1024*1024)
	h := s.Handler()
	cases := map[string]string{
		"not YAML":   "meta: [unclosed",
		"no version": "meta:\n  name: x\ngears: []\n",
		"a gear option that the manifest does not declare": "meta:\n  name: typo\n  version: v1.0.0\ngears:\n  - name: server\n    type: io_tcp\n    config:\n      bogus_option: 1\n",
	}
	for name, doc := range cases {
		rec := uploadScenario(t, h, "", []byte(doc))
		require.Equal(t, http.StatusBadRequest, rec.Code, name+": "+rec.Body.String())
	}
	rec := uploadScenario(t, h, "", []byte(cases["a gear option that the manifest does not declare"]))
	require.True(t, strings.Contains(rec.Body.String(), "bogus_option"), "the refusal must name the option: %s", rec.Body.String())
}

func TestUploadScenarioBoundedByMaxPayload(t *testing.T) {
	s, _ := scenarioServer(t, 64)
	rec := uploadScenario(t, s.Handler(), "", example(t, "scenarios/getting_started.yaml"))
	require.Equal(t, http.StatusRequestEntityTooLarge, rec.Code, rec.Body.String())
}

// A store that cannot hold scenarios refuses the upload, instead of filing a
// scenario somewhere it is not read. Every store the Mixer runs can hold them.
func TestUploadScenarioRefusedWhereTheStoreHoldsNoScenarios(t *testing.T) {
	mgr, err := manager.NewManager(filepath.Join(t.TempDir(), "store"))
	require.NoError(t, err)
	cfg := &config.MixerConfig{}
	cfg.API.AuthToken = uploadToken
	cfg.Mixer.MaxPayloadSize = 2 * 1024 * 1024
	s := &Server{cfg: cfg, gearFactory: gears.NewFactory()}
	shared := struct{ manager.Manager }{mgr}
	rec := uploadScenario(t, s.WithSpecStore(shared).Handler(), "", example(t, "scenarios/getting_started.yaml"))
	require.Equal(t, http.StatusNotImplemented, rec.Code, rec.Body.String())
}

// A name with a space or a dot is one NATS subject token: it is filed with the
// same normalisation as the registry, and a query name is normalised too.
func TestUploadScenarioNormalisesTheName(t *testing.T) {
	s, _ := scenarioServer(t, 2*1024*1024)
	rec := uploadScenario(t, s.Handler(), "?name=pay.ments%20v2&tag=v2.0.0", example(t, "scenarios/getting_started.yaml"))
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
	require.Contains(t, rec.Body.String(), `"urn":"pay_ments_v2:v2.0.0"`)
}
