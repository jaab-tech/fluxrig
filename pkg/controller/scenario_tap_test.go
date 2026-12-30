// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/idgen"
	"github.com/jaab-tech/fluxrig/pkg/registry"
)

// A scenario whose tap the Mixer cannot store is refused at import, and at
// activation when the Mixer's settings changed after the import.
func TestScenarioTapsAreCheckedAgainstTheMixer(t *testing.T) {
	store, _ := newFixtureStore(slog.Default(), ":memory:")
	require.NoError(t, store.Migrate(context.Background()))
	mixerID := uuid.New()
	gen, _ := idgen.New(mixerID)
	sc := NewScenarioController(slog.Default(), store.topo, store, store, gen, mixerID, time.Second)
	ctx := context.Background()
	doc := []byte(`
meta: {version: "1.0.0", name: tapped}
gears:
  - name: enc
    type: codec_iso8583
    taps: {out: {keep: 48h}}
`)
	sc.WithTapLimits(registry.TapLimits{Enabled: true, MaxKeep: 24 * time.Hour})
	_, err := sc.Import(ctx, doc, false)
	require.ErrorContains(t, err, "tap.store.max_keep")

	sc.WithTapLimits(registry.TapLimits{Enabled: true, MaxKeep: 72 * time.Hour})
	name, err := sc.Import(ctx, doc, false)
	require.NoError(t, err)

	sc.WithTapLimits(registry.TapLimits{Enabled: false})
	require.ErrorContains(t, sc.Activate(ctx, name), "tap.store.enabled")
}
