// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package manager

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A mark survives a reload from disk, and a restore is not undone by another
// manager that still holds the older copy of the index.
func TestRetireMarkIsKeptAndRestoreSticks(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	a, err := NewManager(dir)
	require.NoError(t, err)
	_, name, tag, err := a.ImportContent(ctx, specDoc("acme", "1.0.0"), "", "")
	require.NoError(t, err)

	mark := &Retirement{At: time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC), By: "api", Reason: "wrong field 39"}
	require.NoError(t, a.SetRetired(ctx, KindSpec, name, tag, mark))

	b, err := NewManager(dir)
	require.NoError(t, err)
	list, err := b.History(ctx, KindSpec, name)
	require.NoError(t, err)
	require.Len(t, list, 1)
	require.Equal(t, mark, list[0].Retired, "the mark is read back from disk")
	require.True(t, list[0].Latest, "retiring does not move latest")

	require.NoError(t, b.SetRetired(ctx, KindSpec, name, tag, nil))
	// a still holds the mark in memory; its next write must not bring it back.
	_, _, _, err = a.ImportContent(ctx, specDoc("acme", "1.1.0"), "", "")
	require.NoError(t, err)
	c, err := NewManager(dir)
	require.NoError(t, err)
	list, err = c.History(ctx, KindSpec, name)
	require.NoError(t, err)
	for _, it := range list {
		require.Nil(t, it.Retired, it.Tag)
	}
}

func TestRetireNeedsAVersionTheStoreHolds(t *testing.T) {
	ctx := context.Background()
	m := storeWith(t, func(*DefaultManager) {})
	require.ErrorIs(t, m.SetRetired(ctx, KindScenario, "nothing", "v1.0.0", &Retirement{}), ErrNotFound)
}
