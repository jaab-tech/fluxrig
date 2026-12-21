// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/config"
	"github.com/jaab-tech/fluxrig/pkg/registry"
)

type listerFunc func(context.Context) ([]registry.Entity, error)

func (f listerFunc) ListEntities(ctx context.Context) ([]registry.Entity, error) { return f(ctx) }

type activeFunc func(context.Context) (registry.ActiveScenario, error)

func (f activeFunc) GetActive(ctx context.Context) (registry.ActiveScenario, error) { return f(ctx) }

func registryServer() *Server {
	cfg := &config.MixerConfig{}
	cfg.API.AuthToken = uploadToken
	return &Server{cfg: cfg, reg: &MockRegistry{}}
}

// The listing has the nodes, the active pointer without the file, and the
// scenario entities. A part that fails is named, and the others still list.
func TestRegistry_ListsEveryPart(t *testing.T) {
	s := registryServer()
	rack := registry.Entity{EntityID: uuid.New(), Type: "RACK", TypeID: 4, Name: "rack-switch", Online: true}
	gear := registry.Entity{EntityID: uuid.New(), Type: "GEAR", TypeID: 5, Name: "decode-request"}
	s.SetRegistryListing(
		listerFunc(func(context.Context) ([]registry.Entity, error) { return []registry.Entity{rack}, nil }),
		activeFunc(func(context.Context) (registry.ActiveScenario, error) {
			return registry.ActiveScenario{Name: "showcase", Version: "v2.3.1", Content: []byte("gears: []"), ActivatedAt: 7}, nil
		}),
		listerFunc(func(context.Context) ([]registry.Entity, error) { return []registry.Entity{gear}, nil }),
	)
	rec := statsGet(t, s, "/api/v1/registry")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.NotContains(t, rec.Body.String(), "gears: []", "the pointer carries no scenario file")
	var got RegistryListing
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
	require.Equal(t, &ActivePointer{Name: "showcase", Version: "v2.3.1", ActivatedAt: 7}, got.Active)
	require.Len(t, got.Nodes, 1)
	require.Equal(t, "rack-switch", got.Nodes[0].Name)
	require.Len(t, got.Scenario, 1)
	require.Empty(t, got.Problems)

	s.SetRegistryListing(
		listerFunc(func(context.Context) ([]registry.Entity, error) { return nil, errors.New("bus down") }),
		activeFunc(func(context.Context) (registry.ActiveScenario, error) {
			return registry.ActiveScenario{}, registry.ErrNotFound
		}),
		listerFunc(func(context.Context) ([]registry.Entity, error) { return []registry.Entity{gear}, nil }),
	)
	rec = statsGet(t, s, "/api/v1/registry")
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
	require.Nil(t, got.Active, "no scenario was ever activated")
	require.Equal(t, []string{"The nodes cannot be read: bus down"}, got.Problems)
	require.NotNil(t, got.Nodes)
	require.Len(t, got.Scenario, 1)
}

// Without a listing the route says so.
func TestRegistry_NotWired(t *testing.T) {
	rec := statsGet(t, registryServer(), "/api/v1/registry")
	require.Equal(t, http.StatusNotImplemented, rec.Code)
}

// A read session can list the registry.
func TestRegistry_OpenToAReader(t *testing.T) {
	require.True(t, readableBy(readRoutes)(mustRequest(t, "/api/v1/registry")))
}

func mustRequest(t *testing.T, path string) *http.Request {
	t.Helper()
	r, err := http.NewRequest(http.MethodGet, path, nil)
	require.NoError(t, err)
	return r
}
