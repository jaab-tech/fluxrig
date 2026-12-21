// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package telemetry

import (
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A skipped directory keeps its files past the telemetry retention, and the
// rest of the data directory does not.
func TestJanitorLeavesASkippedDirectory(t *testing.T) {
	dir := t.TempDir()
	old := time.Now().AddDate(0, 0, -30)
	write := func(path string) string {
		t.Helper()
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
		require.NoError(t, os.WriteFile(path, []byte("x"), 0o600))
		require.NoError(t, os.Chtimes(path, old, old))
		return path
	}
	telemetry := write(filepath.Join(dir, "metrics", "metrics_1.parquet"))
	kept := write(filepath.Join(dir, "taps", "rack-a", "enc", "2026", "12", "17", "21", "00000000000000000001_1_1.parquet"))

	j := NewJanitor(slog.New(slog.NewTextHandler(io.Discard, nil)), dir, 7, time.Hour)
	j.Skip(filepath.Join(dir, "taps") + "/")
	require.NoError(t, j.clean())

	_, err := os.Stat(telemetry)
	require.True(t, os.IsNotExist(err), "telemetry past retention is removed")
	_, err = os.Stat(kept)
	require.NoError(t, err, "a skipped directory keeps its files")
}
