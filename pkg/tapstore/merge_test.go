// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package tapstore

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// batches writes n batches of size records of rack-a from t0 on, one second
// apart, with sequences from first on.
func batches(t *testing.T, f *Files, first, n, size int) {
	t.Helper()
	for i := range n {
		rows := make([]Row, size)
		seq := first + i*size
		for j := range rows {
			rows[j] = row(t, "rack-a", "gw", fmt.Sprintf("m%05d", seq+j), t0.Add(time.Duration(seq+j)*100*time.Millisecond), 24*time.Hour)
		}
		require.NoError(t, f.Write(context.Background(), uint64(seq), rows))
	}
}

func found(t *testing.T, f *Files) []string {
	t.Helper()
	rows, total, err := f.Query(context.Background(), Query{Oldest: true, Limit: 100000}, t0.Add(time.Hour))
	require.NoError(t, err)
	require.EqualValues(t, total, len(rows))
	return ids(rows)
}

func stored(t *testing.T, f *Files) int {
	t.Helper()
	list, err := f.List()
	require.NoError(t, err)
	return len(list)
}

func TestMergeKeepsEveryRecordOnce(t *testing.T) {
	f := openFiles(t)
	ctx := context.Background()
	during, after := t0.Add(5*time.Minute), t0.Add(2*time.Hour)
	batches(t, f, 1, mergeFiles-1, 2)
	want := found(t, f)
	n, err := f.Merge(ctx, during, 1<<40, 1e6)
	require.NoError(t, err)
	require.Zero(t, n, "an hour that grows waits for more files")

	batches(t, f, 1+2*(mergeFiles-1), 6, 2)
	want = append(want, found(t, f)[len(want):]...)
	require.Len(t, want, 2*(mergeFiles+5))
	n, err = f.Merge(ctx, during, uint64(2*mergeFiles-1), 1e6)
	require.NoError(t, err)
	require.Equal(t, mergeFiles, n, "only the files of confirmed batches")
	require.Equal(t, 6, stored(t, f))
	require.Equal(t, want, found(t, f))

	n, err = f.Merge(ctx, after, 1<<40, 1e6)
	require.NoError(t, err)
	require.Equal(t, 6, n, "the rest once the hour is over")
	require.Equal(t, 1, stored(t, f))
	require.Equal(t, want, found(t, f))
	n, err = f.Merge(ctx, after, 1<<40, 1e6)
	require.NoError(t, err)
	require.Zero(t, n)

	// A joined file is cut and swept like any other.
	cut, err := f.Purge(ctx, Purge{Before: t0.Add(5 * time.Second)})
	require.NoError(t, err)
	require.EqualValues(t, 49, cut)
	require.Equal(t, want[49:], found(t, f))
	swept, err := f.Sweep(t0.Add(48*time.Hour), 0)
	require.NoError(t, err)
	require.Equal(t, 1, swept.Files)
	require.EqualValues(t, len(want)-49, swept.Rows)
	require.Empty(t, swept.Early)
	require.Zero(t, stored(t, f))
}

// The files of a busy port fill a joined one long before there are mergeFiles
// of them, so they do not wait for the end of their hour.
func TestMergeJoinsTheFilesOfABusyPort(t *testing.T) {
	f := openFiles(t)
	ctx, during := context.Background(), t0.Add(5*time.Minute)
	const maxRows = 20 * 50 // at most 50 records a file
	batches(t, f, 1, 12, 10)
	want := found(t, f)
	n, err := f.Merge(ctx, during, 1<<40, maxRows)
	require.NoError(t, err)
	require.Equal(t, 10, n, "two joined files; the last two wait for more")
	require.Equal(t, 4, stored(t, f))
	require.Equal(t, want, found(t, f))
}

// A joined file has a limit, and one that is there already is left alone.
func TestMergeLeavesLargeFiles(t *testing.T) {
	f := openFiles(t)
	ctx, after := context.Background(), t0.Add(2*time.Hour)
	batches(t, f, 1, 12, 10)
	want := found(t, f)
	const maxRows = 20 * 50 // at most 50 records a file
	for _, joined := range []int{12, 0} {
		n, err := f.Merge(ctx, after, 1<<40, maxRows)
		require.NoError(t, err)
		require.Equal(t, joined, n)
		require.Equal(t, want, found(t, f))
	}
	list, err := f.List()
	require.NoError(t, err)
	var rows []int64
	for _, file := range list {
		rows = append(rows, file.Rows)
	}
	require.Equal(t, []int64{50, 50, 20}, rows)
}

// A Mixer that stops after it placed the joined file and before it removed
// the ones it stands for shows each record once, and cleans up at its start.
func TestMergeCutShort(t *testing.T) {
	f := openFiles(t)
	batches(t, f, 1, 5, 2)
	want := found(t, f)
	before, err := f.List()
	require.NoError(t, err)
	copies := map[string][]byte{}
	for _, file := range before {
		copies[file.Path], err = os.ReadFile(file.Path)
		require.NoError(t, err)
	}
	n, err := f.Merge(context.Background(), t0.Add(2*time.Hour), 1<<40, 0)
	require.NoError(t, err)
	require.Equal(t, 5, n)
	for path, data := range copies {
		require.NoError(t, os.WriteFile(path, data, 0o600))
	}
	require.Equal(t, 1, stored(t, f))
	require.Equal(t, want, found(t, f))

	again, err := Open(f.Dir())
	require.NoError(t, err)
	defer func() { _ = again.Close() }()
	require.Equal(t, want, found(t, again))
	left, err := filepath.Glob(filepath.Join(f.Dir(), "*/*/*/*/*/*/*/*"))
	require.NoError(t, err)
	require.Len(t, left, 1)
}

// The writer joins the files of the batches the stream confirmed.
func TestWriterJoinsSmallFiles(t *testing.T) {
	js := startKeepStream(t)
	f := openFiles(t)
	w := &Writer{
		JS: js, Stream: testStream, Files: f, BatchInterval: 10 * time.Millisecond, SweepInterval: 50 * time.Millisecond,
		LeaseCheck: 20 * time.Millisecond, MaxRows: 1e6, Log: quiet, limit: 5, now: func() time.Time { return time.Now().Add(3 * time.Hour) },
	}
	publishKept(t, js, "rack-a", "enc", 1, 40, 24*time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); w.Run(ctx) }()
	defer func() { cancel(); <-done }()
	var rows []Row
	require.Eventually(t, func() bool {
		var err error
		rows, _, err = f.Query(ctx, Query{Limit: 100}, time.Now())
		return err == nil && len(rows) == 40 && stored(t, f) <= 2 // two when an hour ends meanwhile
	}, 20*time.Second, 20*time.Millisecond)
	seen := map[string]bool{}
	for _, id := range ids(rows) {
		seen[id] = true
	}
	require.Len(t, seen, 40)
}
