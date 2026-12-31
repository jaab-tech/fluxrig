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
	"gopkg.in/yaml.v3"

	"github.com/jaab-tech/fluxrig/pkg/config"
	"github.com/jaab-tech/fluxrig/pkg/gears"
	"github.com/jaab-tech/fluxrig/pkg/manager"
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

// The controller holds the active scenario as a registry.Scenario decoded from
// its YAML. The fields only the views read (the region of the Mixer, the labels
// of a gear) must survive that decoding, or the served architecture loses them.
func TestTopologyCalmKeepsTheMixerRegionAndTheGearLabels(t *testing.T) {
	const doc = `
meta:
  name: two-regions
  version: 1.0.0
  mixer_region: east
racks:
  - name: rack-east
    labels: {region: east}
  - name: rack-west
    labels: {region: west}
gears:
  - name: acquirer
    type: io_iso8583
    deploy: rack-east
    config: {mode: client, connect: "scheme:8583"}
    labels: {name: Card scheme, played_by: simulator}
  - name: router
    type: bento
    deploy: rack-west
wires:
  - from: acquirer.out
    to: router.in
    labels: {path: auth}
`
	var active registry.Scenario
	require.NoError(t, yaml.Unmarshal([]byte(doc), &active))

	rec := getCalm(calmServer(t, &active), true)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var a calm.Architecture
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &a))

	names := map[string]string{}
	var gearLabels map[string]any
	for _, n := range a.Nodes {
		names[n.UniqueID] = n.Name
		if meta, _ := n.Metadata[calm.MetadataKey].(map[string]any); meta["gear"] == "acquirer" && meta["kind"] == calm.KindGear {
			gearLabels, _ = meta["labels"].(map[string]any)
		}
	}
	require.Equal(t, "Card scheme", names["external-acquirer"], "the name label names the far side of the socket")
	require.Equal(t, map[string]any{"name": "Card scheme", "played_by": "simulator"}, gearLabels)

	var mixerZone string
	for _, r := range a.Relationships {
		if c := r.Type.ComposedOf; c != nil {
			for _, n := range c.Nodes {
				if n == "mixer" {
					mixerZone = c.Container
				}
			}
		}
	}
	require.NotEmpty(t, mixerZone, "meta.mixer_region nests the Mixer in its zone")
	require.Contains(t, names[mixerZone], "east")
	if p, ok := a.Metadata[calm.MetadataKey].(map[string]any)["problems"]; ok {
		require.Empty(t, p)
	}

	// The fields survive the encoding the controller stores and pushes.
	registered, err := yaml.Marshal(&active)
	require.NoError(t, err)
	var back registry.Scenario
	require.NoError(t, yaml.Unmarshal(registered, &back))
	require.Equal(t, "east", back.Meta.MixerRegion)
	require.Equal(t, "Card scheme", back.Gears[0].Labels["name"])
	require.Equal(t, map[string]string{"path": "auth"}, back.Wires[0].Labels)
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

// The Mixer names the message specification of a socket from its own store, and
// gives its address only when it knows its own.
func TestTopologyCalmNamesTheStoredSpecification(t *testing.T) {
	store, err := manager.NewManager(t.TempDir())
	require.NoError(t, err)
	_, _, tag, err := store.ImportContent(t.Context(), []byte("spec:\n  id: net\n  name: net\n  version: 1.2.0\n"), "net", "")
	require.NoError(t, err)
	active := activeScenario()
	active.Gears[1] = registry.GearSpec{Name: "dst", Type: "codec_iso8583", Deploy: "rack-a", Config: map[string]any{"spec_path": "net:" + tag}}

	socket := func(publicURL string) calm.Interface {
		cfg := &config.MixerConfig{API: config.ApiConfig{AuthToken: "tok", PublicURL: publicURL}}
		s := NewServer(&MockRegistry{}, nil, nil, &MockScenarioController{ActiveScenario: active}, nil, uuid.Nil, uuid.Nil, cfg, nil, nil).WithSpecStore(store)
		s.gearFactory = gears.NewFactory()
		rec := getCalm(s.Handler(), true)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var a calm.Architecture
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &a))
		for _, n := range a.Nodes {
			for _, i := range n.Interfaces {
				if i.UniqueID == "src-socket" {
					return i
				}
			}
		}
		t.Fatal("no socket")
		return calm.Interface{}
	}

	known := socket("https://mixer.example.com/")
	require.Equal(t, calm.ISO8583TCPURL, known.DefinitionURL)
	require.Equal(t, "https://mixer.example.com/api/v1/specs/net/"+tag, known.Config.Protocol.MessageSpec.URL)
	require.Equal(t, "1.2.0", known.MessageSpec.Version)

	unknown := socket("")
	require.Equal(t, known.MessageSpec.SHA256, unknown.MessageSpec.SHA256)
	require.Empty(t, unknown.MessageSpec.URL)
	require.Empty(t, unknown.DefinitionURL)
}
