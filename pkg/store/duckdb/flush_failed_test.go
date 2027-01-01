// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package duckdb

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// A flush that fails keeps the rows for the next one and leaves no file: the
// same rows would be there twice.
func TestFlushTelemetryKeepsTheRowsOfAFailedFlush(t *testing.T) {
	dir := t.TempDir()
	s, err := NewStore(slog.Default(), ":memory:")
	require.NoError(t, err)
	defer func() { _ = s.Close() }()
	ctx := context.Background()
	require.NoError(t, s.Migrate(ctx))
	require.NoError(t, s.AppendRows(ctx, "telemetry_logs", []string{"timestamp", "entity_id", "body"},
		[][]any{{time.Now(), uuid.New(), "a"}, {time.Now(), uuid.New(), "b"}}))
	rows := func() (n int) {
		require.NoError(t, s.DB().QueryRow("SELECT count(*) FROM telemetry_logs").Scan(&n))
		return n
	}
	files := func() int {
		got, errGlob := filepath.Glob(filepath.Join(dir, "telemetry/logs/*/*/*/*/*.parquet"))
		require.NoError(t, errGlob)
		return len(got)
	}

	// A file where the directory of the logs must be.
	blocked := filepath.Join(dir, "telemetry", "logs")
	require.NoError(t, os.MkdirAll(filepath.Dir(blocked), 0o750))
	require.NoError(t, os.WriteFile(blocked, nil, 0o600))
	require.Error(t, s.FlushTelemetry(ctx, dir))
	require.Equal(t, 2, rows())

	require.NoError(t, os.Remove(blocked))
	require.NoError(t, s.FlushTelemetry(ctx, dir))
	require.Zero(t, rows())
	require.Equal(t, 1, files())
}
