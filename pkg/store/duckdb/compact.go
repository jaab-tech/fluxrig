// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package duckdb

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jaab-tech/fluxrig/pkg/utils"
)

// compactMargin is how long after the end of an hour its folder is left alone:
// a flush that started in the last moment of the hour still writes there.
const compactMargin = time.Minute

// compactedTag names the file that holds the records of a compacted hour.
const compactedTag = "compacted"

// CompactTelemetry merges the Parquet files of each closed hour into one file,
// for the logs, the metrics and the spans of this store. A flush writes a file
// every few seconds, so an hour holds hundreds of files, and a query opens
// every file of its window. It returns how many hour folders it compacted.
//
// The merged file is <kind>_compacted_<nanos>.parquet, where nanos is the name
// time of the newest file it replaces. The retention sweep dates a file by
// that suffix, so the hour is kept as long as its newest file would have been.
//
// Run it only on a store whose files this Mixer alone writes: the local
// telemetry store. Two calls do not overlap. A query never sees
// an hour twice or not at all, because the swap of the files runs under
// filesMu.
func (s *Store) CompactTelemetry(ctx context.Context, now time.Time) (int, error) {
	s.compactMu.Lock()
	defer s.compactMu.Unlock()
	compacted := 0
	for _, kind := range []string{"logs", "metrics", "spans"} {
		root := filepath.Join(s.dataDir, "telemetry", kind)
		hours, err := closedHours(root, now)
		if err != nil {
			return compacted, err
		}
		for _, dir := range hours {
			if err := ctx.Err(); err != nil {
				return compacted, err
			}
			done, err := s.compactHour(ctx, dir, kind)
			if err != nil {
				return compacted, fmt.Errorf("compact %s: %w", dir, err)
			}
			if done {
				compacted++
			}
		}
	}
	return compacted, nil
}

// closedHours lists the hour folders under root whose hour ended at least
// compactMargin before now.
func closedHours(root string, now time.Time) ([]string, error) {
	var dirs []string
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || !d.IsDir() {
			return nil
		}
		rel, _ := filepath.Rel(root, path)
		hour, errHour := time.Parse("2006/01/02/15", filepath.ToSlash(rel))
		if errHour != nil {
			return nil
		}
		if !hour.Add(time.Hour + compactMargin).After(now) {
			dirs = append(dirs, path)
		}
		return filepath.SkipDir
	})
	if os.IsNotExist(err) {
		err = nil
	}
	return dirs, err
}

// compactHour merges the files of one hour folder. It reports false when the
// folder needed nothing.
func (s *Store) compactHour(ctx context.Context, dir, kind string) (bool, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false, err
	}
	var files []string
	var newest, merged int64 = -1, -1
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() {
			continue
		}
		if strings.HasSuffix(name, ".tmp") {
			// What a compaction that stopped left: it never became a file
			// that queries read.
			_ = os.Remove(filepath.Join(dir, name))
			continue
		}
		if !strings.HasSuffix(name, ".parquet") {
			continue
		}
		nanos, ok := nameNanos(name)
		if !ok {
			continue
		}
		if strings.Contains(name, "_"+compactedTag+"_") && nanos > merged {
			merged = nanos
		}
		files = append(files, name)
		if nanos > newest {
			newest = nanos
		}
	}

	// A compaction that stopped after it renamed the merged file and before
	// it removed every file it merged leaves files the merged file already
	// holds: all of them have a name time at or before the merged one.
	var stale, keep []string
	for _, f := range files {
		n, _ := nameNanos(f)
		if merged >= 0 && n <= merged && !strings.Contains(f, "_"+compactedTag+"_") {
			stale = append(stale, f)
		} else {
			keep = append(keep, f)
		}
	}
	if len(stale) > 0 {
		s.filesMu.Lock()
		for _, f := range stale {
			_ = os.Remove(filepath.Join(dir, f))
		}
		s.filesMu.Unlock()
	}
	if len(keep) < 2 {
		return len(stale) > 0, nil
	}

	sort.Strings(keep)
	paths := make([]string, len(keep))
	for i, f := range keep {
		paths[i] = filepath.Join(dir, f)
	}
	final := filepath.Join(dir, fmt.Sprintf("%s_%s_%d.parquet", kind, compactedTag, newest))
	tmp := final + ".tmp"
	if err := s.MergeParquet(ctx, paths, tmp); err != nil {
		_ = os.Remove(tmp)
		return false, err
	}
	// On the disk before the files it replaces are gone from it.
	if err := utils.SyncPaths(tmp); err != nil {
		_ = os.Remove(tmp)
		return false, err
	}

	s.filesMu.Lock()
	defer s.filesMu.Unlock()
	if err := os.Rename(tmp, final); err != nil {
		_ = os.Remove(tmp)
		return false, err
	}
	if err := utils.SyncPaths(dir); err != nil {
		return false, err
	}
	for _, f := range keep {
		if filepath.Join(dir, f) == final {
			continue
		}
		if err := os.Remove(filepath.Join(dir, f)); err != nil && !os.IsNotExist(err) {
			return true, err
		}
	}
	return true, nil
}

// nameNanos is the name time of a telemetry file: the epoch nanoseconds after
// its last underscore.
func nameNanos(name string) (int64, bool) {
	base := strings.TrimSuffix(name, ".parquet")
	i := strings.LastIndex(base, "_")
	if i < 0 {
		return 0, false
	}
	n, err := strconv.ParseInt(base[i+1:], 10, 64)
	return n, err == nil
}

// MergeParquet writes the rows of the Parquet files srcs into one Parquet
// file at dst, by column name: a column that only some of the files have is
// null in the rows of the others. It does not take filesMu: the caller owns
// srcs and dst and puts dst in place.
func (s *Store) MergeParquet(ctx context.Context, srcs []string, dst string) error {
	if len(srcs) == 0 {
		return fmt.Errorf("merge parquet: no files")
	}
	quoted := make([]string, len(srcs))
	for i, f := range srcs {
		quoted[i] = "'" + strings.ReplaceAll(f, "'", "''") + "'"
	}
	// The file list is a literal of paths the caller chose, quoted; the
	// target is a value, bound as one.
	_, err := s.db.ExecContext(ctx,
		"COPY (SELECT * FROM read_parquet(["+strings.Join(quoted, ", ")+"], union_by_name = true)) TO ? (FORMAT 'parquet', COMPRESSION 'zstd')",
		dst)
	return err
}
