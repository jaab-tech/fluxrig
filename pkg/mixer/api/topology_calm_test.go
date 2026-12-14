// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/config"
	"github.com/jaab-tech/fluxrig/pkg/gears"
	"github.com/jaab-tech/fluxrig/pkg/registry"
	"github.com/jaab-tech/fluxrig/pkg/viz/calm"
)

func calmServer(t *testing.T, active *registry.Scenario) http.Handler {
	t.Helper()
	cfg := &config.MixerConfig{API: config.ApiConfig{AuthToken: "tok"}}
	s := NewServer(&MockRegistry{}, nil, nil, &MockScenarioController{ActiveScenario: active}, nil, uuid.Nil, uuid.Nil, cfg, nil, nil)
	s.gearFactory = gears.NewFactory()
	return s.Handler()
}

func getCalm(h http.Handler, withToken bool) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, "/api/v1/topology/calm", nil)
	if withToken {
		req.Header.Set("Authorization", "Bearer tok")
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}

func activeScenario() *registry.Scenario {
	return &registry.Scenario{
		Meta:  registry.ScenarioMeta{Name: "Active Switch", Version: "2.0.0"},
		Racks: []registry.RackTarget{{Name: "rack-a"}, {Name: "rack-b"}},
		Gears: []registry.GearSpec{
			{Name: "src", Type: "io_iso8583", Deploy: "rack-a", Config: map[string]any{"mode": "server", "bind": ":8583"}},
			{Name: "dst", Type: "bento", Deploy: "rack-b"},
		},
		Wires: []registry.WireSpec{{From: "src.out", To: "dst.in"}, {From: "dst.out", To: "missing.in"}},
	}
}

// The active scenario is served as a CALM architecture: the Racks and the gears
// deployed to them, with what each stands for in metadata.fluxrig, and the
// irregularities named.
func TestTopologyCalmDescribesTheActiveScenario(t *testing.T) {
	rec := getCalm(calmServer(t, activeScenario()), true)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, "application/json", rec.Header().Get("Content-Type"))

	var a calm.Architecture
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &a))
	require.Equal(t, calm.SchemaURL, a.Schema)
	require.Equal(t, "Active Switch", a.Name)

	kinds := map[string]string{}
	racks := map[string]string{}
	for _, n := range a.Nodes {
		meta, _ := n.Metadata[calm.MetadataKey].(map[string]any)
		kinds[n.UniqueID], _ = meta["kind"].(string)
		if meta["kind"] == calm.KindRack {
			racks[n.UniqueID], _ = meta["rack"].(string)
		}
	}
	require.Equal(t, calm.KindRack, kinds["rack-a"])
	require.Equal(t, calm.KindGear, kinds["src"])
	require.Equal(t, calm.KindMixer, kinds["mixer"])
	require.Equal(t, calm.KindMissing, kinds["missing"])
	require.Equal(t, map[string]string{"rack-a": "rack-a", "rack-b": "rack-b"}, racks)

	deployed := map[string][]string{}
	for _, r := range a.Relationships {
		if c := r.Type.DeployedIn; c != nil {
			deployed[c.Container] = c.Nodes
		}
	}
	require.Equal(t, []string{"src"}, deployed["rack-a"])
	require.Equal(t, []string{"dst"}, deployed["rack-b"])

	problems, _ := a.Metadata[calm.MetadataKey].(map[string]any)["problems"].([]any)
	require.Len(t, problems, 1)
	require.Contains(t, problems[0], "missing")
}

func TestTopologyCalmNeedsAnActiveScenarioAndTheToken(t *testing.T) {
	require.Equal(t, http.StatusNotFound, getCalm(calmServer(t, nil), true).Code, "no scenario is active")
	require.Equal(t, http.StatusUnauthorized, getCalm(calmServer(t, activeScenario()), false).Code)
}

func TestTopologyCalmWithNoScenarioController(t *testing.T) {
	cfg := &config.MixerConfig{API: config.ApiConfig{AuthToken: "tok"}}
	h := NewServer(&MockRegistry{}, nil, nil, nil, nil, uuid.Nil, uuid.Nil, cfg, nil, nil).Handler()
	require.Equal(t, http.StatusServiceUnavailable, getCalm(h, true).Code)
}
