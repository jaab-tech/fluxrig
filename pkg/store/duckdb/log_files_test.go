// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package duckdb

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/jaab-tech/fluxrig/pkg/registry"
)

// writeLogFile writes one log record, with body and timestamp at, to a
// Parquet file in dir under the store's log folder.
func writeLogFile(t *testing.T, s *Store, dir, body string, at time.Time) {
	t.Helper()
	full := filepath.Join(s.dataDir, "telemetry", "logs", dir)
	if err := os.MkdirAll(full, 0o750); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(full, "logs_"+body+".parquet")
	if _, err := s.db.Exec(`COPY (SELECT ?::TIMESTAMPTZ AS timestamp, 'issuer' AS entity_name, 'INFO' AS severity,
		?::VARCHAR AS body, '{}' AS attributes, '' AS trace_id) TO '`+path+`' (FORMAT 'parquet')`, at, body); err != nil {
		t.Fatal(err)
	}
}

// A query reads the hour folders that can hold its window: from one hour
// before the hour of since, for a record whose clock ran ahead, and every
// later folder, for a record that arrived late. An older folder is not read.
func TestQueryLogs_ReadsTheHourFoldersOfTheWindow(t *testing.T) {
	s, err := NewStore(slog.Default(), filepath.Join(t.TempDir(), "mixer.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err = s.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	since := time.Date(2026, 12, 19, 10, 20, 0, 0, time.UTC)
	in := since.Add(5 * time.Minute)
	hour := func(h int) string { return time.Date(2026, 12, 19, h, 0, 0, 0, time.UTC).Format("2006/01/02/15") }
	// The record's timestamp is inside the window in every file, so only
	// the folder decides whether the query finds it.
	writeLogFile(t, s, hour(8), "two-hours-before", in)
	writeLogFile(t, s, hour(9), "clock-ahead", in)
	writeLogFile(t, s, hour(10), "on-time", in)
	writeLogFile(t, s, hour(13), "late", in)
	writeLogFile(t, s, "imported", "outside-the-hours", in)

	logs, err := s.QueryLogs(context.Background(), registry.LogQuery{Since: since, Until: since.Add(time.Hour), Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, l := range logs {
		got = append(got, l.Body)
	}
	sort.Strings(got)
	want := []string{"clock-ahead", "late", "on-time", "outside-the-hours"}
	if len(got) != len(want) {
		t.Fatalf("bodies = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("bodies = %v, want %v", got, want)
		}
	}
	if files := s.telemetryFiles("spans", since); files != "" {
		t.Errorf("a kind with no folder: files = %s, want none", files)
	}
}
