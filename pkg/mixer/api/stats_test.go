// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/config"
	"github.com/jaab-tech/fluxrig/pkg/manager"
	"github.com/jaab-tech/fluxrig/pkg/registry"
	"github.com/jaab-tech/fluxrig/pkg/wasm/catalog"
)

func statsGet(t *testing.T, s *Server, path string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.Header.Set("Authorization", "Bearer "+uploadToken)
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)
	return rec
}

func logStatsServer(fn func(context.Context, registry.LogQuery) ([]registry.LogCount, error)) *Server {
	cfg := &config.MixerConfig{}
	cfg.API.AuthToken = uploadToken
	return &Server{cfg: cfg, reg: &MockRegistry{LogStatsFunc: fn}}
}

// The counts come back in total, by severity and by entity, the busiest
// entity first, and the answer names the window it counted.
func TestLogStats_CountsByEntityAndSeverity(t *testing.T) {
	var asked registry.LogQuery
	s := logStatsServer(func(_ context.Context, q registry.LogQuery) ([]registry.LogCount, error) {
		asked = q
		return []registry.LogCount{
			{EntityName: "issuer", Severity: "ERROR", Count: 2},
			{EntityName: "issuer", Severity: "INFO", Count: 3},
			{EntityName: "sim-node-01", Severity: "INFO", Count: 64},
		}, nil
	})

	before := time.Now()
	rec := statsGet(t, s, "/api/v1/telemetry/logs/stats?since=1h&entity=issuer&min_level=info")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, "issuer", asked.EntityName)
	require.Equal(t, "info", asked.MinLevel)
	require.WithinDuration(t, before.Add(-time.Hour), asked.Since, 5*time.Second)
	require.True(t, asked.Until.IsZero(), "no until runs the window to now")

	var got LogStats
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
	require.EqualValues(t, 69, got.Total)
	require.Equal(t, map[string]int64{"ERROR": 2, "INFO": 67}, got.BySeverity)
	require.Nil(t, got.Until)
	require.Len(t, got.Entities, 2)
	require.Equal(t, "sim-node-01", got.Entities[0].EntityName)
	require.Equal(t, EntityLogCount{EntityName: "issuer", Total: 5, BySeverity: map[string]int64{"ERROR": 2, "INFO": 3}}, got.Entities[1])
}

// With no start, the window is the default of the log query, and the answer
// says so. With no logs, the lists are empty, not null.
func TestLogStats_DefaultWindowAndNoLogs(t *testing.T) {
	s := logStatsServer(func(context.Context, registry.LogQuery) ([]registry.LogCount, error) { return nil, nil })
	before := time.Now()
	rec := statsGet(t, s, "/api/v1/telemetry/logs/stats")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.JSONEq(t, `{"since":"`+gotSince(t, rec)+`","total":0,"by_severity":{},"entities":[]}`, rec.Body.String())
	since, err := time.Parse(time.RFC3339Nano, gotSince(t, rec))
	require.NoError(t, err)
	require.WithinDuration(t, before.Add(-registry.DefaultLogWindow), since, 5*time.Second)
}

func gotSince(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var m map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &m))
	return m["since"].(string)
}

// A parameter that is not valid is refused with what is wrong, not read as
// "no filter".
func TestLogStats_RefusesBadParameters(t *testing.T) {
	s := logStatsServer(func(_ context.Context, q registry.LogQuery) ([]registry.LogCount, error) {
		if q.MinLevel == "loud" {
			return nil, registry.ErrUnknownLevel
		}
		return nil, nil
	})
	for _, path := range []string{
		"/api/v1/telemetry/logs/stats?since=yesterday",
		"/api/v1/telemetry/logs/stats?until=soon",
		"/api/v1/telemetry/logs/stats?min_level=loud",
	} {
		rec := statsGet(t, s, path)
		require.Equal(t, http.StatusBadRequest, rec.Code, path)
	}
}

// When the telemetry goes to a collector, the Mixer has nothing to count
// and says where to look.
func TestLogStats_TelemetryElsewhere(t *testing.T) {
	s := logStatsServer(func(context.Context, registry.LogQuery) ([]registry.LogCount, error) {
		return nil, registry.ErrTelemetryElsewhere
	})
	rec := statsGet(t, s, "/api/v1/telemetry/logs/stats")
	require.Equal(t, http.StatusNotImplemented, rec.Code)
	require.Contains(t, rec.Body.String(), "collector")
}

// listCatalog lists mods, or fails with err.
type listCatalog struct {
	fakeCatalog
	mods []catalog.WasmMetadata
}

func (c listCatalog) List(context.Context) ([]catalog.WasmMetadata, error) { return c.mods, c.err }

func kindOf(t *testing.T, st StoreStats, kind string) StoreKindStats {
	t.Helper()
	for _, k := range st.Kinds {
		if k.Kind == kind {
			return k
		}
	}
	t.Fatalf("no %s in %+v", kind, st)
	return StoreKindStats{}
}

// The totals count names, versions and bytes of each kind, from the same
// listings the store serves.
func TestStoreStats_TotalsEachKind(t *testing.T) {
	s, mgr := scenarioServer(t, 2*1024*1024)
	spec := example(t, "specs/acme-auth.yaml")
	_, _, _, err := mgr.ImportContent(context.Background(), spec, "", "")
	require.NoError(t, err)
	scen := example(t, "scenarios/getting_started.yaml")
	_, _, _, err = mgr.(manager.ScenarioContentImporter).ImportScenarioContent(context.Background(), scen, "", "")
	require.NoError(t, err)
	_, _, _, err = mgr.(manager.ScenarioContentImporter).ImportScenarioContent(context.Background(), scen, "", "v9.9.9")
	require.NoError(t, err)
	s.wasmCatalog = listCatalog{mods: []catalog.WasmMetadata{{Hash: "a", SizeBytes: 100}, {Hash: "b", SizeBytes: 50}}}

	rec := statsGet(t, s, "/api/v1/store/stats")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var got StoreStats
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))

	require.Equal(t, StoreKindStats{Kind: "spec", Names: 1, Versions: 1, Bytes: int64(len(spec))}, kindOf(t, got, "spec"))
	require.Equal(t, StoreKindStats{Kind: "scenario", Names: 1, Versions: 2, Bytes: 2 * int64(len(scen))}, kindOf(t, got, "scenario"))
	require.Equal(t, StoreKindStats{Kind: "wasm", Names: 2, Versions: 2, Bytes: 150}, kindOf(t, got, "wasm"))
}

// A kind that cannot be read says why, and the others are still counted.
func TestStoreStats_OneKindFailing(t *testing.T) {
	s, mgr := scenarioServer(t, 2*1024*1024)
	_, _, _, err := mgr.ImportContent(context.Background(), example(t, "specs/acme-auth.yaml"), "", "")
	require.NoError(t, err)
	s.wasmCatalog = listCatalog{fakeCatalog: fakeCatalog{err: errors.New("the bus is down")}}

	rec := statsGet(t, s, "/api/v1/store/stats")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var got StoreStats
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
	require.Equal(t, 1, kindOf(t, got, "spec").Versions)
	require.Equal(t, "the bus is down", kindOf(t, got, "wasm").Error)

	s.specs = nil
	s.wasmCatalog = nil
	rec = statsGet(t, s, "/api/v1/store/stats")
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
	for _, k := range got.Kinds {
		require.NotEmpty(t, k.Error, k.Kind)
	}
}
