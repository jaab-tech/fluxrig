// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package utils

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSyncPaths(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "a", "b", "c")
	require.NoError(t, MkdirAllSynced(root, dir, 0o750))
	require.NoError(t, MkdirAllSynced(root, dir, 0o750), "a directory that exists")
	var paths []string
	for _, name := range []string{"1", "2", "3", "4", "5", "6", "7", "8", "9", "10"} {
		p := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(p, []byte(name), 0o600))
		paths = append(paths, p)
	}
	require.NoError(t, SyncPaths(append(paths, dir)...))
	require.NoError(t, SyncPaths())
	require.ErrorIs(t, SyncPaths(paths[0], filepath.Join(dir, "gone")), os.ErrNotExist)
}
