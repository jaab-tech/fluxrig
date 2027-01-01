// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package tapstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/jaab-tech/fluxrig/pkg/utils"
)

// A batch adds one file for each port, every few seconds, and a search opens
// each file it may need: with thousands of them that takes most of its time.
// Merge joins the small files of a port and hour.
const (
	// mergeRows is the most rows a joined file has. The sweep removes whole
	// files, so a larger one would also make the row cap coarser.
	mergeRows = 20000
	// mergeFiles is how many files of an hour that still grows make a merge
	// worth it. Files with the rows of a whole joined one need no more: those
	// of a busy port have so many that it takes a few only.
	mergeFiles = 64
	// mergeAfter is how long after its end an hour gets no more records, but
	// for the ones of an outage.
	mergeAfter = 10 * time.Minute
	// mergeTime ends the merges of one pass; the next pass goes on.
	mergeTime = 2 * time.Second
)

// Merge joins small files whose first record has a sequence of confirmed at
// most: the stream never hands their batches again, which would write their
// files again. maxRows is the row cap of a Rack. It returns how many files it
// joined.
func (f *Files) Merge(ctx context.Context, now time.Time, confirmed uint64, maxRows int64) (int, error) {
	list, err := f.List()
	if err != nil {
		return 0, err
	}
	limit := int64(mergeRows)
	if maxRows > 0 {
		limit = min(limit, maxRows/20)
	}
	var (
		joined int
		errs   []error
		start  = time.Now()
	)
	for _, run := range mergeRuns(list, now, confirmed, limit) {
		if ctx.Err() != nil || time.Since(start) > mergeTime {
			break
		}
		n, errRun := f.mergeRun(ctx, run)
		joined += n
		errs = append(errs, errRun)
	}
	return joined, errors.Join(errs...)
}

// mergeRuns picks the files to join. The files of a run follow each other in
// their directory, because the joined file stands for every file between its
// first and its last. list is sorted by hour and sequence.
func mergeRuns(list []File, now time.Time, confirmed uint64, limit int64) [][]File {
	byDir := map[string][]File{}
	var dirs []string
	for _, file := range list {
		dir := filepath.Dir(file.Path)
		if byDir[dir] == nil {
			dirs = append(dirs, dir)
		}
		byDir[dir] = append(byDir[dir], file)
	}
	var runs [][]File
	for _, dir := range dirs {
		var (
			run  []File
			rows int64
		)
		end := func(full bool) {
			if len(run) >= mergeFiles || len(run) > 1 && (full || now.After(run[0].Hour.Add(time.Hour+mergeAfter))) {
				runs = append(runs, run)
			}
			run, rows = nil, 0
		}
		for _, file := range byDir[dir] {
			if file.First > confirmed {
				break
			}
			if file.Rows > limit/2 || !now.Before(file.Expires) {
				end(false)
				continue
			}
			if rows+file.Rows > limit {
				end(true)
			}
			run = append(run, file)
			rows += file.Rows
		}
		end(false)
	}
	return runs
}

// mergeRun writes one file with the rows of the files of run, and removes
// them. A Mixer that stops between the two leaves files that the new one
// stands for: List does not return them, and Open removes them.
func (f *Files) mergeRun(ctx context.Context, run []File) (int, error) {
	f.writing.Lock()
	defer f.writing.Unlock()
	var (
		first, last = run[0], run[len(run)-1]
		rows        int64
		expires     time.Time
	)
	for _, file := range run {
		// A purge may have removed a file since the list was made.
		if _, err := os.Stat(file.Path); err != nil {
			return 0, nil //nolint:nilerr // the next pass makes a new list
		}
		rows += file.Rows
		if file.Expires.After(expires) {
			expires = file.Expires
		}
	}
	path := filepath.Join(filepath.Dir(first.Path), fileName(first.First, rows, expires, last.Last))
	tmp := path + ".tmp"
	if _, err := f.db.ExecContext(ctx, "COPY (SELECT * FROM read_parquet("+sqlList(paths(run))+")) TO $path (FORMAT 'parquet', COMPRESSION 'zstd')",
		sql.Named("path", tmp)); err != nil {
		_ = os.Remove(tmp)
		return 0, fmt.Errorf("tapstore: join %d files of %s: %w", len(run), filepath.Dir(path), err)
	}
	// On the disk before the files it stands for are gone from it.
	if err := utils.SyncPaths(tmp); err != nil {
		_ = os.Remove(tmp)
		return 0, fmt.Errorf("tapstore: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return 0, fmt.Errorf("tapstore: place %s: %w", path, err)
	}
	if err := utils.SyncPaths(filepath.Dir(path)); err != nil {
		return 0, fmt.Errorf("tapstore: %w", err)
	}
	f.reading.Lock()
	defer f.reading.Unlock()
	for _, file := range run {
		_ = os.Remove(file.Path)
	}
	return len(run), nil
}

// fileName names a stored file. last is the sequence of the last batch it
// holds; a file of one batch does not name it.
func fileName(first uint64, rows int64, expires time.Time, last uint64) string {
	name := fmt.Sprintf("%020d_%d_%d", first, rows, expires.Unix())
	if last > first {
		name += fmt.Sprintf("_%d", last)
	}
	return name + ".parquet"
}

// current splits list into the files that hold the records, and the ones a
// joined file stands for.
func current(list []File) (files, replaced []File) {
	joined := map[string][]File{}
	for _, file := range list {
		if file.Last > file.First {
			dir := filepath.Dir(file.Path)
			joined[dir] = append(joined[dir], file)
		}
	}
	if len(joined) == 0 {
		return list, nil
	}
	for _, file := range list {
		covered := false
		for _, j := range joined[filepath.Dir(file.Path)] {
			if j.First <= file.First && file.Last <= j.Last && j.Last-j.First > file.Last-file.First {
				covered = true
				break
			}
		}
		if covered {
			replaced = append(replaced, file)
		} else {
			files = append(files, file)
		}
	}
	return files, replaced
}
