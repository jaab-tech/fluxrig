// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package registry

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestValidKind(t *testing.T) {
	assert.True(t, ValidKind(""))
	assert.True(t, ValidKind(KindRobotRunner))
	assert.False(t, ValidKind("gateway"))
}

func TestKeepKind(t *testing.T) {
	runner := map[string]any{AttrKind: KindRobotRunner}
	assert.Nil(t, KeepKind(nil, nil))
	assert.Equal(t, KindRobotRunner, KindOf(KeepKind(runner, nil)), "a runner stays a runner")
	assert.Empty(t, KindOf(KeepKind(nil, runner)), "a Rack stays a Rack")
	assert.Equal(t, "x", KeepKind(nil, map[string]any{"other": "x", AttrKind: KindRobotRunner})["other"], "other attributes are kept")
}
