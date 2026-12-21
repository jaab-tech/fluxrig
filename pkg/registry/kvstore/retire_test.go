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

// The mark is kept in the version record: listings carry it, the bytes and
// "latest" do not change, a re-import of the same bytes keeps it, and a
// restore removes it.
func TestSpecStore_RetireAndRestore(t *testing.T) {
	ctx := context.Background()
	s := newSpecStore(t, 1<<20)
	_, name, tag, err := s.ImportScenarioContent(ctx, scenarioDoc("payments", "v1.0.0"), "", "")
	require.NoError(t, err)

	mark := &manager.Retirement{At: time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC), By: "api", Reason: "superseded"}
	require.NoError(t, s.SetRetired(ctx, manager.KindScenario, name, tag, mark))

	list, err := s.ListScenarios(ctx)
	require.NoError(t, err)
	require.Len(t, list, 1)
	require.Equal(t, mark, list[0].Retired)
	require.True(t, list[0].Latest)
	_, err = s.LoadScenario(ctx, name, tag)
	require.NoError(t, err, "the bytes stay")

	_, _, _, err = s.ImportScenarioContent(ctx, scenarioDoc("payments", "v1.0.0"), "", "")
	require.NoError(t, err)
	hist, err := s.History(ctx, manager.KindScenario, name)
	require.NoError(t, err)
	require.Equal(t, mark, hist[0].Retired, "the same bytes again do not clear the mark")

	require.NoError(t, s.SetRetired(ctx, manager.KindScenario, name, tag, nil))
	hist, err = s.History(ctx, manager.KindScenario, name)
	require.NoError(t, err)
	require.Nil(t, hist[0].Retired)

	require.ErrorIs(t, s.SetRetired(ctx, manager.KindSpec, name, tag, mark), registry.ErrNotFound, "a spec of that name is another artefact")
}

func TestSpecStore_RetireNeedsTheLease(t *testing.T) {
	ctx := context.Background()
	js := startJetStream(t)
	b, err := EnsureSpecBucket(ctx, js, SpecBucketConfig{Name: "specs_retire_lease", MaxSize: 1 << 20})
	require.NoError(t, err)
	lease := NewLease(NewMemoryBucket(time.Minute), uuid.New(), LeaseConfig{TTL: time.Minute, Renew: time.Second}, nil, nil)
	s := NewSpecStore(b, 1<<20, lease)
	require.ErrorIs(t, s.SetRetired(ctx, manager.KindScenario, "payments", "v1.0.0", nil), registry.ErrNotLeaseHolder)
}
