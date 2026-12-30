// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package kvstore

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/manager"
	"github.com/jaab-tech/fluxrig/pkg/registry"
)

func scenarioDoc(name, version string) []byte {
	doc := "meta:\n  name: " + name + "\n"
	if version != "" {
		doc += "  version: " + version + "\n"
	}
	return []byte(doc + "gears: []\n")
}

// A scenario is filed under its own key prefix in the shared store: the same
// rules as a spec (the same bytes are one artefact, a changed tag is refused),
// and a spec and a scenario of one name never collide.
func TestSpecStore_ScenariosAreVersionedBesideSpecs(t *testing.T) {
	ctx := context.Background()
	s := newSpecStore(t, 1<<20)

	hash, name, tag, err := s.ImportScenarioContent(ctx, scenarioDoc("payments", "v1.0.0"), "", "")
	require.NoError(t, err)
	require.Equal(t, "payments", name)
	require.Equal(t, "v1.0.0", tag)

	again, _, _, err := s.ImportScenarioContent(ctx, scenarioDoc("payments", "v1.0.0"), "", "")
	require.NoError(t, err, "identical bytes are the same artefact")
	require.Equal(t, hash, again)

	changed := append(scenarioDoc("payments", "v1.0.0"), []byte("# changed\n")...)
	_, _, _, err = s.ImportScenarioContent(ctx, changed, "", "")
	require.ErrorIs(t, err, manager.ErrVersionExists, "another content under the same tag is refused")

	// A spec called "payments" is a different artefact with its own versions.
	_, _, _, err = s.ImportContent(ctx, specDoc("payments", "1.0.0", ""), "", "")
	require.NoError(t, err)

	scen, err := s.History(ctx, manager.KindScenario, "payments")
	require.NoError(t, err)
	require.Len(t, scen, 1)
	require.Equal(t, manager.KindScenario, scen[0].Kind)
	require.Equal(t, hash, scen[0].Hash)

	spec, err := s.History(ctx, manager.KindSpec, "payments")
	require.NoError(t, err)
	require.Len(t, spec, 1)
	require.Equal(t, manager.KindSpec, spec[0].Kind)
	require.NotEqual(t, hash, spec[0].Hash)
}

// A scenario with no declared version takes the next minor, as a spec does.
func TestSpecStore_ScenarioWithoutVersionGetsTheNextMinor(t *testing.T) {
	ctx := context.Background()
	s := newSpecStore(t, 1<<20)
	_, _, tag, err := s.ImportScenarioContent(ctx, scenarioDoc("auto", ""), "", "")
	require.NoError(t, err)
	require.Equal(t, "v0.1.0", tag)
	changed := append(scenarioDoc("auto", ""), []byte("# changed\n")...)
	_, _, tag, err = s.ImportScenarioContent(ctx, changed, "", "")
	require.NoError(t, err)
	require.Equal(t, "v0.2.0", tag)
}

// The listing of the shared store is the specs, as before scenarios could be
// filed in it; a scenario is read through History.
func TestSpecStore_ListStaysSpecsOnly(t *testing.T) {
	ctx := context.Background()
	s := newSpecStore(t, 1<<20)
	_, _, _, err := s.ImportContent(ctx, specDoc("visa", "1.0.0", ""), "", "")
	require.NoError(t, err)
	_, _, _, err = s.ImportScenarioContent(ctx, scenarioDoc("payments", "v1.0.0"), "", "")
	require.NoError(t, err)

	list, err := s.List(ctx)
	require.NoError(t, err)
	require.Len(t, list, 1)
	require.Equal(t, manager.KindSpec, list[0].Kind)
	require.Equal(t, "visa", list[0].Name)
}

func TestSpecStore_ScenarioHistoryNamesWhatIsThere(t *testing.T) {
	ctx := context.Background()
	s := newSpecStore(t, 1<<20)
	_, err := s.History(ctx, manager.KindScenario, "nothing")
	require.ErrorIs(t, err, registry.ErrNotFound)
}

// Only the lease holder writes a scenario to the shared store, as for a spec.
func TestSpecStore_ScenarioNeedsTheLease(t *testing.T) {
	ctx := context.Background()
	js := startJetStream(t)
	b, err := EnsureSpecBucket(ctx, js, SpecBucketConfig{Name: "specs_scenario_lease", MaxSize: 1 << 20})
	require.NoError(t, err)
	lease := NewLease(NewMemoryBucket(time.Minute), uuid.New(), LeaseConfig{TTL: time.Minute, Renew: time.Second}, nil, nil)
	s := NewSpecStore(b, 1<<20, lease)

	_, _, _, err = s.ImportScenarioContent(ctx, scenarioDoc("payments", "v1.0.0"), "", "")
	require.ErrorIs(t, err, registry.ErrNotLeaseHolder)

	held, err := lease.Acquire(ctx)
	require.NoError(t, err)
	require.True(t, held)
	_, _, _, err = s.ImportScenarioContent(ctx, scenarioDoc("payments", "v1.0.0"), "", "")
	require.NoError(t, err)
}

// A scenario reads back as it was filed, by its tag and by "latest"; a name or
// tag the store does not hold is not found, and a spec of the same name is
// never read in its place.
func TestSpecStore_LoadScenarioReadsItBack(t *testing.T) {
	ctx := context.Background()
	s := newSpecStore(t, 1<<20)
	v1 := scenarioDoc("payments", "v1.0.0")
	_, _, _, err := s.ImportScenarioContent(ctx, v1, "", "")
	require.NoError(t, err)
	v2 := append(scenarioDoc("payments", "v2.0.0"), []byte("# second\n")...)
	_, _, _, err = s.ImportScenarioContent(ctx, v2, "", "")
	require.NoError(t, err)
	_, _, _, err = s.ImportContent(ctx, specDoc("payments", "9.9.9", ""), "", "")
	require.NoError(t, err)

	got, err := s.LoadScenario(ctx, "payments", "v1.0.0")
	require.NoError(t, err)
	require.Equal(t, v1, got)

	latest, err := s.LoadScenario(ctx, "payments", "latest")
	require.NoError(t, err)
	require.Equal(t, v2, latest)

	_, err = s.LoadScenario(ctx, "payments", "v9.9.9")
	require.ErrorIs(t, err, registry.ErrNotFound)
	_, err = s.LoadScenario(ctx, "nothing", "v1.0.0")
	require.ErrorIs(t, err, registry.ErrNotFound)
}

// The shared store lists its scenarios, and only them: the specs have their own
// listing.
func TestSpecStore_ListScenarios(t *testing.T) {
	ctx := context.Background()
	s := newSpecStore(t, 1<<20)
	_, _, _, err := s.ImportContent(ctx, specDoc("visa", "1.0.0", ""), "", "")
	require.NoError(t, err)
	for _, doc := range [][]byte{scenarioDoc("payments", "v1.0.0"), scenarioDoc("payments", "v2.0.0"), scenarioDoc("billing", "v0.3.0")} {
		_, _, _, err = s.ImportScenarioContent(ctx, doc, "", "")
		require.NoError(t, err)
	}

	list, err := s.ListScenarios(ctx)
	require.NoError(t, err)
	var got []string
	for _, it := range list {
		require.Equal(t, manager.KindScenario, it.Kind)
		got = append(got, it.Name+":"+it.Tag)
	}
	require.Equal(t, []string{"billing:v0.3.0", "payments:v2.0.0", "payments:v1.0.0"}, got)

	empty, err := newSpecStore(t, 1<<20).ListScenarios(ctx)
	require.NoError(t, err)
	require.Empty(t, empty)
}
