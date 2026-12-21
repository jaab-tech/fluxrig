// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package kvstore

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/registry"
)

var runnerAttrs = map[string]any{registry.AttrKind: registry.KindRobotRunner}

// A node that enrolls with a kind keeps it, and the reads name it.
func TestRegisterEntity_KeepsTheKind(t *testing.T) {
	s, _, _ := newTestStore(t)
	ctx := context.Background()
	r, err := s.RegisterEntity(ctx, typeRack, uuid.New(), "runner-a", boot, "ip", 1, "v1", nil, runnerAttrs, uuid.New())
	require.NoError(t, err)
	assert.Equal(t, registry.KindRobotRunner, r.Kind)

	got, err := s.Get(ctx, r.MachineID)
	require.NoError(t, err)
	assert.Equal(t, registry.KindRobotRunner, got.Kind)
	list, err := s.List(ctx, "")
	require.NoError(t, err)
	require.Len(t, list, 1)
	assert.Equal(t, registry.KindRobotRunner, list[0].Kind)

	// A Hello without a kind does not turn it into a Rack.
	back, err := s.RegisterEntity(ctx, typeRack, r.MachineID, "runner-a", r.Secret, "ip", 1, "v2", nil, nil, uuid.New())
	require.NoError(t, err)
	assert.Equal(t, registry.KindRobotRunner, back.Kind)
}

// A Rack cannot enroll again as another kind, under its identity or by
// adopting its name.
func TestRegisterEntity_ARackStaysARack(t *testing.T) {
	s, _, _ := newTestStore(t)
	ctx := context.Background()
	r := register(t, s, "rack-a")
	assert.Empty(t, r.Kind)

	back, err := s.RegisterEntity(ctx, typeRack, r.MachineID, "rack-a", r.Secret, "ip", 1, "v1", nil, runnerAttrs, uuid.New())
	require.NoError(t, err)
	assert.Empty(t, back.Kind)

	adopted, err := s.RegisterEntity(ctx, typeRack, uuid.New(), "rack-a", r.Secret, "ip", 1, "v1", nil, runnerAttrs, uuid.New())
	require.NoError(t, err)
	assert.Empty(t, adopted.Kind)
}
