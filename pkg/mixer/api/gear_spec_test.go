// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/config"
	"github.com/jaab-tech/fluxrig/pkg/manager"
	"github.com/jaab-tech/fluxrig/pkg/registry"
)

// gearSpecServer is a Mixer API whose active scenario has one gear per way a
// gear can name its spec, and whose store holds the reference spec.
func gearSpecServer(t *testing.T, spec []byte) http.Handler {
	t.Helper()
	dir := t.TempDir()
	mgr, err := manager.NewManager(filepath.Join(dir, "store"))
	require.NoError(t, err)
	src := filepath.Join(dir, "iso.yaml")
	require.NoError(t, os.WriteFile(src, spec, 0o600))
	_, _, _, err = mgr.Import(context.Background(), src, "", "")
	require.NoError(t, err)

	active := &registry.Scenario{
		Meta: registry.ScenarioMeta{Name: "s", Version: "1.0.0"},
		Gears: []registry.GearSpec{
			{Name: "by-ref", Type: "codec_iso8583", Config: map[string]any{"spec_path": "iso8583-v87-ascii:v3.1.0"}},
			{Name: "by-alias", Type: "codec_iso8583", Config: map[string]any{"spec": "iso8583-v87-ascii:v3.1.0"}},
			{Name: "by-file", Type: "codec_iso8583", Config: map[string]any{"spec_path": "specs/iso.yaml"}},
			{Name: "outside", Type: "codec_iso8583", Config: map[string]any{"spec_path": "../secret.yaml"}},
			{Name: "absolute", Type: "codec_iso8583", Config: map[string]any{"spec_path": "/etc/passwd.yaml"}},
			{Name: "missing-file", Type: "codec_iso8583", Config: map[string]any{"spec_path": "specs/none.yaml"}},
			{Name: "not-in-store", Type: "codec_iso8583", Config: map[string]any{"spec_path": "nothing:v1"}},
			{Name: "no-spec", Type: "bento"},
		},
	}
	cfg := &config.MixerConfig{API: config.ApiConfig{AuthToken: "tok"}}
	cfg.Registry.SpecMaxSize = 1 << 20
	s := NewServer(&MockRegistry{}, nil, nil, &MockScenarioController{ActiveScenario: active}, nil, uuid.Nil, uuid.Nil, cfg, nil, nil)
	return s.WithSpecStore(mgr).Handler()
}

func getGearSpec(h http.Handler, gear, query string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, "/api/v1/scenario/active/gears/"+gear+"/spec/doc"+query, nil)
	req.Header.Set("Authorization", "Bearer tok")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}

// The reference of the spec a gear uses is rendered for a person, whichever way
// the scenario names the spec: a store reference, the legacy key, or a file
// that sits where the Mixer runs.
func TestGearSpecDocRendersTheSpecTheGearUses(t *testing.T) {
	// The file is found from where the Mixer runs, like a scenario run from its own directory.
	spec := referenceSpec(t)
	work := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(work, "specs"), 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(work, "specs", "iso.yaml"), spec, 0o600))
	t.Chdir(work)
	h := gearSpecServer(t, spec)

	for _, gear := range []string{"by-ref", "by-alias", "by-file"} {
		t.Run(gear, func(t *testing.T) {
			rec := getGearSpec(h, gear, "")
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			require.True(t, strings.HasPrefix(rec.Header().Get("Content-Type"), "text/html"))
			require.Contains(t, rec.Body.String(), "ISO 8583:1987 (ASCII)")
			require.Equal(t, "no-store", rec.Header().Get("Cache-Control"))
		})
	}

	rec := getGearSpec(h, "by-ref", "?format=markdown")
	require.Equal(t, http.StatusOK, rec.Code)
	require.True(t, strings.HasPrefix(rec.Header().Get("Content-Type"), "text/markdown"))
}

// What cannot be shown says why, so the operator knows what to change.
func TestGearSpecDocSaysWhyThereIsNothingToShow(t *testing.T) {
	spec := referenceSpec(t)
	t.Chdir(t.TempDir())
	h := gearSpecServer(t, spec)

	for name, tc := range map[string]struct {
		gear, query string
		status      int
		says        string
	}{
		"a file outside the directory":  {"outside", "", http.StatusUnprocessableEntity, "outside the Mixer's directory"},
		"an absolute path":              {"absolute", "", http.StatusUnprocessableEntity, "outside the Mixer's directory"},
		"a file the Mixer does not see": {"missing-file", "", http.StatusNotFound, "Import it into the store"},
		"a reference not in the store":  {"not-in-store", "", http.StatusNotFound, "no spec"},
		"a gear with no spec":           {"no-spec", "", http.StatusNotFound, "names no spec"},
		"a gear that is not there":      {"ghost", "", http.StatusNotFound, "no gear"},
		"an unknown scope":              {"by-ref", "?scope=internal", http.StatusBadRequest, "unknown scope"},
		"an unknown format":             {"by-ref", "?format=pdf", http.StatusBadRequest, "unknown format"},
	} {
		t.Run(name, func(t *testing.T) {
			rec := getGearSpec(h, tc.gear, tc.query)
			require.Equal(t, tc.status, rec.Code, rec.Body.String())
			require.Contains(t, rec.Body.String(), tc.says)
		})
	}
}

// A path in the scenario must not be a way to read files: only a YAML file
// under the Mixer's directory is opened, and the answer is the same whether or
// not the file outside exists.
func TestGearSpecDocDoesNotReadOutsideTheDirectory(t *testing.T) {
	spec := referenceSpec(t)
	parent := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(parent, "secret.yaml"), spec, 0o600))
	work := filepath.Join(parent, "work")
	require.NoError(t, os.Mkdir(work, 0o750))
	t.Chdir(work)

	rec := getGearSpec(gearSpecServer(t, spec), "outside", "")
	require.Equal(t, http.StatusUnprocessableEntity, rec.Code)
	require.NotContains(t, rec.Body.String(), "ISO 8583")
}

func TestGearSpecDocNeedsTheTokenAndAnActiveScenario(t *testing.T) {
	h := gearSpecServer(t, referenceSpec(t))
	req := httptest.NewRequest(http.MethodGet, "/api/v1/scenario/active/gears/by-ref/spec/doc", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	require.Equal(t, http.StatusUnauthorized, w.Code)

	cfg := &config.MixerConfig{API: config.ApiConfig{AuthToken: "tok"}}
	none := NewServer(&MockRegistry{}, nil, nil, &MockScenarioController{}, nil, uuid.Nil, uuid.Nil, cfg, nil, nil).Handler()
	require.Equal(t, http.StatusNotFound, getGearSpec(none, "by-ref", "").Code)
}
