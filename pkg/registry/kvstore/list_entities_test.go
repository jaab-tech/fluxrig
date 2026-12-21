// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package kvstore

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The listing holds every node of every type, with its presence and kind,
// and never the secret or the configuration.
func TestListEntities_EveryNodeWithoutSecrets(t *testing.T) {
	s, _, _ := newTestStore(t)
	ctx := context.Background()
	rack := register(t, s, "rack-a")
	require.NoError(t, s.Heartbeat(ctx, rack.MachineID, nil, map[string]any{"token": "kept-out"}))
	_, err := s.RegisterEntity(ctx, typeRack, uuid.New(), "runner-a", boot, "ip", 1, "v1", nil, runnerAttrs, uuid.New())
	require.NoError(t, err)
	require.NoError(t, s.UpsertSelf(ctx, typeSnake, uuid.New(), "embedded-snake", "ip", 4222, "v1", nil))

	got, err := s.ListEntities(ctx)
	require.NoError(t, err)
	by := map[string]string{}
	for _, e := range got {
		by[e.Name] = e.Type + "/" + e.Kind
	}
	assert.Equal(t, map[string]string{"rack-a": "RACK/", "runner-a": "RACK/robot-runner", "embedded-snake": "SNAKE/"}, by)
	for _, e := range got {
		if e.Name == "rack-a" {
			assert.True(t, e.Online, "a Rack that sent a heartbeat is online")
		}
	}
	raw, err := json.Marshal(got)
	require.NoError(t, err)
	assert.NotContains(t, string(raw), rack.Secret)
	assert.NotContains(t, string(raw), "kept-out")
	assert.NotContains(t, string(raw), "secret")
}

// An empty registry lists nothing, as an empty list.
func TestListEntities_Empty(t *testing.T) {
	s, _, _ := newTestStore(t)
	got, err := s.ListEntities(context.Background())
	require.NoError(t, err)
	assert.NotNil(t, got)
	assert.Empty(t, got)
}
