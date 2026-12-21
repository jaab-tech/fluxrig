// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package ingest

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/store/duckdb"
)

func TestParseRemoteName(t *testing.T) {
	cases := []struct {
		name string
		want remoteFile
		ok   bool
	}{
		{"logs/2026/12/20/10/logs_00000000000000000042.parquet", remoteFile{first: 42, last: 42}, true},
		{"logs_00000000000000000042.tag1.parquet", remoteFile{first: 42, last: 42}, true},
		{"metrics_compacted_00000000000000000003-00000000000000000090.parquet", remoteFile{3, 90, true}, true},
		{"metrics_compacted_00000000000000000003-00000000000000000090.abc.parquet", remoteFile{3, 90, true}, true},
		{"metrics_compacted_00000000000000000090-00000000000000000003.parquet", remoteFile{}, false},
		{"logs_compacted_1767735924810.parquet", remoteFile{}, false},
		{"notes.parquet", remoteFile{}, false},
	}
	for _, c := range cases {
		got, ok := parseRemoteName(c.name)
		assert.Equal(t, c.ok, ok, c.name)
		assert.Equal(t, c.want, got, c.name)
	}
}

func TestLiveObjects(t *testing.T) {
	objs := []RemoteObject{
		{Key: "h/logs_00000000000000000001.parquet"},
		{Key: "h/logs_00000000000000000050.parquet"},
		{Key: "h/logs_00000000000000000120.parquet"},
		{Key: "h/logs_compacted_00000000000000000001-00000000000000000050.parquet"},
		{Key: "h/logs_compacted_00000000000000000001-00000000000000000120.parquet"},
		{Key: "h/other.parquet"},
	}
	live, covered := liveObjects(objs)
	keys := func(os []RemoteObject) []string {
		var out []string
		for _, o := range os {
			out = append(out, filepath.Base(o.Key))
		}
		return out
	}
	assert.Equal(t, []string{"logs_compacted_00000000000000000001-00000000000000000120.parquet", "other.parquet"}, keys(live))
	assert.Len(t, covered, 4, "the batches and the narrower merged file are not read")
}

// compactorFor merges the shared store of the stream js, with the stream's
// ack floor.
func compactorFor(t *testing.T, js jetstream.JetStream, remote Remote, held func() bool) *RemoteCompactor {
	t.Helper()
	store := mixerStore(t)
	return &RemoteCompactor{
		Remote: remote, Store: store, Dir: store.TelemetryDir(), Held: held,
		AckFloor: func(ctx context.Context) (uint64, error) {
			cons, err := js.Consumer(ctx, "flux-telemetry", SharedDurable)
			if err != nil {
				return 0, err
			}
			info, err := cons.Info(ctx)
			if err != nil {
				return 0, err
			}
			return info.AckFloor.Stream, nil
		},
		Interval: time.Minute, Log: quiet,
	}
}

// hours counts the hour folders of keys: a test that runs across the turn of
// an hour has batches in two.
func hours(keys []string) int {
	dirs := map[string]bool{}
	for _, k := range keys {
		dirs[filepath.Dir(k)] = true
	}
	return len(dirs)
}

func logKeys(t *testing.T, remote Remote) []string {
	t.Helper()
	objs, err := remote.List(context.Background(), "logs/")
	require.NoError(t, err)
	var out []string
	for _, o := range objs {
		out = append(out, o.Key)
	}
	return out
}

// The holder merges the batch files of a settled hour into one file. A
// reader that cached the batches before drops them and reads the merged
// file, and every line is read once before, during and after the merge.
func TestRemoteCompactor_MergesASettledHour(t *testing.T) {
	js := startTelemetryStream(t)
	remote := &fakeRemote{}
	w := startWriter(t, js, remote, nil)
	w.held.Store(true)
	publishLines(t, js, 1, 10)
	waitStored(t, remote, 10)
	publishLines(t, js, 11, 20)
	waitStored(t, remote, 20)
	publishLines(t, js, 21, 30)
	waitStored(t, remote, 30)
	w.cancel()
	<-w.done
	before := logKeys(t, remote)
	require.Greater(t, len(before), hours(before), "several batches in an hour to merge")

	// A reader that cached the batches before the merge.
	reader := mixerStore(t)
	cache := &Cache{Dir: reader.TelemetryDir(), Remote: remote, Log: quiet, Lock: reader.FilesLocker()}
	reader.SetBeforeQuery(cache.Sync)
	readAll := func() map[string]int {
		logs, err := reader.QueryLogsFiltered(context.Background(), duckdb.LogQuery{Since: time.Now().Add(-time.Hour), Limit: 100000})
		require.NoError(t, err)
		seen := map[string]int{}
		for _, l := range logs {
			seen[l.Body]++
		}
		return seen
	}
	require.Len(t, readAll(), 30)
	orig := filepath.Join(t.TempDir(), "orig.parquet")
	require.NoError(t, remote.Get(context.Background(), before[0], orig))

	// Not settled yet: nothing merges.
	c := compactorFor(t, js, remote, func() bool { return true })
	n, err := c.Pass(context.Background(), time.Now())
	require.NoError(t, err)
	assert.Zero(t, n)
	assert.Equal(t, before, logKeys(t, remote))

	// Settled: the hour merges into one file.
	later := time.Now().Add(settleAfter + 2*time.Hour)
	n, err = c.Pass(context.Background(), later)
	require.NoError(t, err)
	after := logKeys(t, remote)
	require.Len(t, after, hours(before), "one file per hour")
	for _, k := range after {
		assert.Contains(t, filepath.Base(k), "logs_compacted_")
	}
	assert.GreaterOrEqual(t, n, 1)

	seen := readAll()
	assert.Len(t, seen, 30)
	for line, count := range seen {
		assert.Equal(t, 1, count, "%s read %d times", line, count)
	}
	local, _ := filepath.Glob(filepath.Join(reader.TelemetryDir(), "logs", "*", "*", "*", "*", "*.parquet"))
	require.Len(t, local, len(after), "the reader keeps only the merged files")
	for _, f := range local {
		assert.Contains(t, filepath.Base(f), "logs_compacted_")
	}

	// A delete that failed leaves a batch file beside the merged one: it is
	// not read, and the next holder removes it.
	_, err = remote.Put(context.Background(), before[0], orig)
	require.NoError(t, err)
	assert.Equal(t, 30, len(stored(t, remote)))
	for line, count := range stored(t, remote) {
		assert.Equal(t, 1, count, "%s read %d times", line, count)
	}
	n, err = compactorFor(t, js, remote, func() bool { return true }).Pass(context.Background(), later)
	require.NoError(t, err)
	assert.Zero(t, n)
	assert.Equal(t, after, logKeys(t, remote))
}

// An hour whose batches the stream has not confirmed does not merge, and a
// Mixer that does not hold the lease merges nothing.
func TestRemoteCompactor_WaitsForTheAckFloorAndTheLease(t *testing.T) {
	js := startTelemetryStream(t)
	remote := &fakeRemote{}
	w := startWriter(t, js, remote, nil)
	w.held.Store(true)
	publishLines(t, js, 1, 10)
	waitStored(t, remote, 10)
	publishLines(t, js, 11, 20)
	waitStored(t, remote, 20)
	w.cancel()
	<-w.done
	before := logKeys(t, remote)
	later := time.Now().Add(settleAfter + 2*time.Hour)

	c := compactorFor(t, js, remote, func() bool { return true })
	c.AckFloor = func(context.Context) (uint64, error) { return 1, nil }
	n, err := c.Pass(context.Background(), later)
	require.NoError(t, err)
	assert.Zero(t, n)
	assert.Equal(t, before, logKeys(t, remote))

	n, err = compactorFor(t, js, remote, func() bool { return false }).Pass(context.Background(), later)
	require.NoError(t, err)
	assert.Zero(t, n)
	assert.Equal(t, before, logKeys(t, remote))

	// The first compactor tries again once the floor moves.
	c.AckFloor = compactorFor(t, js, remote, nil).AckFloor
	n, err = c.Pass(context.Background(), later)
	require.NoError(t, err)
	assert.GreaterOrEqual(t, n, 1)
	assert.Len(t, logKeys(t, remote), hours(before))
	for _, k := range logKeys(t, remote) {
		assert.True(t, strings.Contains(k, compactedInfix), k)
	}
}
