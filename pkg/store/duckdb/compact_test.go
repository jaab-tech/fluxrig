// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package duckdb

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jaab-tech/fluxrig/pkg/registry"
)

func fileStore(t *testing.T) *Store {
	t.Helper()
	s, err := NewStore(slog.Default(), filepath.Join(t.TempDir(), "mixer.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err = s.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	return s
}

// writeFlushFile writes one log record as a flush names it:
// logs_<nanos>.parquet in the hour folder of at.
func writeFlushFile(t *testing.T, s *Store, body string, at time.Time) string {
	t.Helper()
	dir := filepath.Join(s.dataDir, "telemetry", "logs", at.UTC().Format("2006/01/02/15"))
	if err := os.MkdirAll(dir, 0o750); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, fmt.Sprintf("logs_%d.parquet", at.UnixNano()))
	if _, err := s.db.Exec(`COPY (SELECT ?::TIMESTAMPTZ AS timestamp, 'issuer' AS entity_name, 'INFO' AS severity,
		?::VARCHAR AS body, '{}' AS attributes, '' AS trace_id) TO '`+path+`' (FORMAT 'parquet')`, at, body); err != nil {
		t.Fatal(err)
	}
	return path
}

func parquetNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

// A closed hour becomes one file that holds every record of it, and a query
// finds each record once. The open hour is left as it is.
func TestCompactTelemetry_MergesClosedHours(t *testing.T) {
	s := fileStore(t)
	ctx := context.Background()
	closed := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	var newest time.Time
	for i := range 5 {
		newest = closed.Add(time.Duration(i) * 5 * time.Second)
		writeFlushFile(t, s, fmt.Sprintf("closed-%d", i), newest)
	}
	open := closed.Add(time.Hour)
	writeFlushFile(t, s, "open-0", open)
	writeFlushFile(t, s, "open-1", open.Add(5*time.Second))
	now := open.Add(30 * time.Minute)

	n, err := s.CompactTelemetry(ctx, now)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("compacted %d hours, want 1", n)
	}
	closedDir := filepath.Join(s.dataDir, "telemetry", "logs", closed.Format("2006/01/02/15"))
	want := fmt.Sprintf("logs_compacted_%d.parquet", newest.UnixNano())
	if got := parquetNames(t, closedDir); len(got) != 1 || got[0] != want {
		t.Fatalf("closed hour holds %v, want [%s]", got, want)
	}
	if got := parquetNames(t, filepath.Join(s.dataDir, "telemetry", "logs", open.Format("2006/01/02/15"))); len(got) != 2 {
		t.Fatalf("open hour holds %v, want its 2 files", got)
	}

	logs, err := s.QueryLogs(ctx, registry.LogQuery{Since: closed.Add(-time.Minute), Until: now, Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]int{}
	for _, l := range logs {
		seen[l.Body]++
	}
	if len(logs) != 7 || len(seen) != 7 {
		t.Fatalf("query found %d records (%v), want 7 distinct", len(logs), seen)
	}

	// A second pass finds nothing to do.
	if n, err = s.CompactTelemetry(ctx, now); err != nil || n != 0 {
		t.Fatalf("second pass: compacted %d, err %v; want 0, nil", n, err)
	}
}

// A compaction that stopped half way leaves a temporary file, or the files it
// merged next to the merged one. The next pass removes both, and the hour
// still holds each record once.
func TestCompactTelemetry_FinishesAStoppedCompaction(t *testing.T) {
	s := fileStore(t)
	ctx := context.Background()
	hour := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	a := writeFlushFile(t, s, "a", hour)
	b := writeFlushFile(t, s, "b", hour.Add(5*time.Second))
	now := hour.Add(2 * time.Hour)
	dir := filepath.Dir(a)

	// Keep copies of the originals, then compact.
	keep := map[string][]byte{}
	for _, p := range []string{a, b} {
		data, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		keep[p] = data
	}
	if _, err := s.CompactTelemetry(ctx, now); err != nil {
		t.Fatal(err)
	}
	// Put the originals back, as if the removal had not run, and leave a
	// temporary file.
	for p, data := range keep {
		if err := os.WriteFile(p, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "logs_compacted_1.parquet.tmp"), []byte("partial"), 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := s.CompactTelemetry(ctx, now); err != nil {
		t.Fatal(err)
	}
	want := fmt.Sprintf("logs_compacted_%d.parquet", hour.Add(5*time.Second).UnixNano())
	if got := parquetNames(t, dir); len(got) != 1 || got[0] != want {
		t.Fatalf("hour holds %v, want [%s]", got, want)
	}
	logs, err := s.QueryLogs(ctx, registry.LogQuery{Since: hour.Add(-time.Minute), Until: now, Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	if len(logs) != 2 {
		t.Fatalf("query found %d records, want 2", len(logs))
	}
}

// The name of a merged file ends in the name time of its newest file, which
// is what the retention sweep reads.
func TestNameNanos(t *testing.T) {
	for name, want := range map[string]int64{
		"logs_1766138400000000000.parquet":           1766138400000000000,
		"logs_compacted_1766138405000000000.parquet": 1766138405000000000,
	} {
		if got, ok := nameNanos(name); !ok || got != want {
			t.Errorf("nameNanos(%q) = %d, %v; want %d", name, got, ok, want)
		}
	}
	if _, ok := nameNanos("imported.parquet"); ok {
		t.Error("a name without a time must not parse")
	}
}

// Queries that run while a compaction swaps the files always find every
// record once: never a file that was removed, never an hour twice.
func TestCompactTelemetry_WhileQueries(t *testing.T) {
	s := fileStore(t)
	ctx := context.Background()
	start := time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)
	total := 0
	for h := range 6 {
		for i := range 4 {
			writeFlushFile(t, s, fmt.Sprintf("h%d-%d", h, i), start.Add(time.Duration(h)*time.Hour+time.Duration(i)*time.Second))
			total++
		}
	}
	now := start.Add(8 * time.Hour)
	done := make(chan error, 1)
	go func() {
		_, err := s.CompactTelemetry(ctx, now)
		done <- err
	}()
	for {
		logs, err := s.QueryLogs(ctx, registry.LogQuery{Since: start.Add(-time.Minute), Until: now, Limit: 1000})
		if err != nil {
			t.Fatal(err)
		}
		if len(logs) != total {
			t.Fatalf("query found %d records, want %d", len(logs), total)
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
			return
		default:
		}
	}
}
