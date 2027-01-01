// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package tapstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/tap"
)

var t0 = time.Date(2026, 12, 17, 21, 15, 0, 0, time.UTC)

func recordData(t *testing.T, rec tap.Record) []byte {
	t.Helper()
	data, err := json.Marshal(rec)
	require.NoError(t, err)
	return data
}

func row(t *testing.T, rack, gear, id string, at time.Time, keep time.Duration) Row {
	t.Helper()
	r, ok, err := RowOf(rack, gear, "out", recordData(t, tap.Record{
		Time: at, MsgID: id, Direction: tap.Out, MTI: "0200", Flow: tap.FlowRequest, Key: "000001|T1",
		KeepMillis: keep.Milliseconds(),
	}))
	require.NoError(t, err)
	require.True(t, ok)
	return r
}

func openFiles(t *testing.T) *Files {
	t.Helper()
	f, err := Open(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { _ = f.Close() })
	return f
}

func countRows(t *testing.T, f *Files) int {
	t.Helper()
	list, err := f.List()
	require.NoError(t, err)
	if len(list) == 0 {
		return 0
	}
	db, err := sql.Open("duckdb", "")
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	var n int
	require.NoError(t, db.QueryRow("SELECT count(*) FROM read_parquet(?)", filepath.Join(f.Dir(), "*/*/*/*/*/*/*/*.parquet")).Scan(&n))
	return n
}

// A record names its Rack, gear and port by the subject it came on, not by
// what it says, and keeps its whole JSON. A record without a keep is not a
// row.
func TestRowOfTrustsTheSubject(t *testing.T) {
	r, ok, err := RowOf("rack-a", "enc", "out", recordData(t, tap.Record{
		Time: t0, Rack: "rack-b", Gear: "../../etc", Port: "..", MsgID: "m1", KeepMillis: time.Hour.Milliseconds(),
	}))
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, "rack-a", r.Rack)
	require.Equal(t, "enc", r.Gear)
	require.Equal(t, "out", r.Port)
	require.Contains(t, r.Record, `"port":"out"`)
	require.Equal(t, t0.Add(time.Hour), r.ExpiresAt)
	require.Contains(t, r.Record, `"rack":"rack-a"`)

	_, ok, err = RowOf("rack-a", "enc", "out", recordData(t, tap.Record{Time: t0, MsgID: "m2"}))
	require.NoError(t, err)
	require.False(t, ok)
	_, _, err = RowOf("rack-a", "enc", "out", []byte("not json"))
	require.Error(t, err)
}

// A batch lands in one file per Rack, gear and hour, named by its first
// sequence, its rows and its latest expiry. Written again, it replaces them.
func TestWriteSplitsByRackGearAndHourAndReplacesABatch(t *testing.T) {
	f := openFiles(t)
	ctx := context.Background()
	rows := []Row{
		row(t, "rack-a", "enc", "m1", t0, time.Hour),
		row(t, "rack-a", "enc", "m2", t0.Add(time.Minute), 2*time.Hour),
		row(t, "rack-a", "dec", "m3", t0, time.Hour),
		row(t, "rack-b", "enc", "m4", t0.Add(time.Hour), time.Hour),
	}
	require.NoError(t, f.Write(ctx, 7, rows))

	list, err := f.List()
	require.NoError(t, err)
	require.Len(t, list, 3)
	first := list[0]
	require.Equal(t, uint64(7), first.First)
	require.Equal(t, t0.Truncate(time.Hour), first.Hour)
	require.Equal(t, 4, countRows(t, f))

	var enc File
	for _, file := range list {
		if file.Rack == "rack-a" && file.Gear == "enc" {
			enc = file
		}
	}
	require.Equal(t, int64(2), enc.Rows)
	require.Equal(t, t0.Add(time.Minute+2*time.Hour).Unix(), enc.Expires.Unix(), "the latest expiry of the file")

	// The same batch, read again with one more record, replaces its files.
	require.NoError(t, f.Write(ctx, 7, append(rows, row(t, "rack-a", "enc", "m5", t0.Add(2*time.Minute), time.Hour))))
	list, err = f.List()
	require.NoError(t, err)
	require.Len(t, list, 3)
	require.Equal(t, 5, countRows(t, f))
}

// The sweep removes the files whose rows have all expired, then the oldest
// files of a Rack over the row cap, and leaves no empty directory.
func TestSweepRemovesExpiredAndSurplusFiles(t *testing.T) {
	f := openFiles(t)
	ctx := context.Background()
	require.NoError(t, f.Write(ctx, 1, []Row{row(t, "rack-a", "enc", "m1", t0, time.Minute)}))
	require.NoError(t, f.Write(ctx, 2, []Row{row(t, "rack-a", "enc", "m2", t0.Add(time.Hour), 24*time.Hour), row(t, "rack-a", "enc", "m3", t0.Add(time.Hour), 24*time.Hour)}))
	require.NoError(t, f.Write(ctx, 3, []Row{row(t, "rack-a", "enc", "m4", t0.Add(2*time.Hour), 24*time.Hour)}))
	require.NoError(t, f.Write(ctx, 4, []Row{row(t, "rack-b", "enc", "m5", t0, 24*time.Hour)}))

	swept, err := f.Sweep(t0.Add(3*time.Hour), 2)
	require.NoError(t, err)
	require.Equal(t, 2, swept.Files, "the expired file, then the oldest file of rack-a")
	require.Equal(t, int64(3), swept.Rows)
	require.Equal(t, map[string]int64{"rack-a": 2}, swept.Early, "the expired one was not early")

	list, err := f.List()
	require.NoError(t, err)
	require.Len(t, list, 2)
	require.Equal(t, uint64(4), list[0].First, "rack-b is under its own cap")
	require.Equal(t, uint64(3), list[1].First, "the newest file of rack-a stays")

	_, err = os.Stat(filepath.Join(f.Dir(), "rack-a", "enc", "out", t0.Format("2006/01/02/15")))
	require.True(t, os.IsNotExist(err), "an emptied hour leaves no directory")
}

// A file half written when the Mixer stopped is removed when the store opens.
func TestOpenRemovesHalfWrittenFiles(t *testing.T) {
	dir := t.TempDir()
	half := filepath.Join(dir, "rack-a", "enc", "out", "2026", "12", "17", "21", "00000000000000000001_1_1.parquet.tmp")
	require.NoError(t, os.MkdirAll(filepath.Dir(half), 0o750))
	require.NoError(t, os.WriteFile(half, []byte("half"), 0o600))
	f, err := Open(dir)
	require.NoError(t, err)
	defer func() { _ = f.Close() }()
	_, err = os.Stat(half)
	require.True(t, os.IsNotExist(err))
}
