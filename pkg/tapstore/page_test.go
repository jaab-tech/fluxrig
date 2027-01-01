// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package tapstore

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A page holds the whole records, in its order, also when they come from more
// files than one statement reads.
func TestAPageFromManyFiles(t *testing.T) {
	f := openFiles(t)
	ctx := context.Background()
	const files = 2*readFiles + 3
	var want []string
	for i := range files {
		// Two ports take turns, so the order of the page is not the order of
		// the files.
		a := row(t, "rack-a", "enc", fmt.Sprintf("a%03d", i), t0.Add(time.Duration(i)*time.Second), 24*time.Hour)
		b := row(t, "rack-b", "it's", fmt.Sprintf("b%03d", i), t0.Add(time.Duration(i)*time.Second), 24*time.Hour)
		require.NoError(t, f.Write(ctx, uint64(i+1), []Row{b, a}))
		want = append(want, a.MsgID, b.MsgID)
	}
	rows, total, err := f.Query(ctx, Query{Oldest: true, Limit: 1000}, t0)
	require.NoError(t, err)
	require.EqualValues(t, len(want), total)
	require.Equal(t, want, ids(rows))
	for _, r := range rows {
		require.Contains(t, r.Record, `"msg_id":"`+r.MsgID+`"`)
		require.Equal(t, r.MsgID[:1], r.Rack[len("rack-"):], "the record is the one of its place")
	}
	slices.Reverse(want)
	rows, _, err = f.Query(ctx, Query{Limit: 7, Offset: 5}, t0)
	require.NoError(t, err)
	require.Equal(t, want[5:12], ids(rows))
	rows, total, err = f.Query(ctx, Query{Offset: 1000}, t0)
	require.NoError(t, err)
	require.EqualValues(t, len(want), total)
	require.Empty(t, rows, "past the end")
}

// A search does not hold the records it does not return. The engine gets less
// memory than the records take.
func TestASearchDoesNotHoldEveryRecord(t *testing.T) {
	f := openFiles(t)
	ctx := context.Background()
	rows := make([]Row, 5000)
	for b := range 8 {
		for i := range rows {
			id := fmt.Sprintf("%d-%05d", b, i)
			rows[i] = Row{MsgID: id, Rack: "rack-a", Gear: "enc", Port: "out", At: t0.Add(time.Duration(b*len(rows)+i) * time.Millisecond),
				ExpiresAt: t0.Add(time.Hour), Record: id + strings.Repeat("x", 4000)}
		}
		require.NoError(t, f.Write(ctx, uint64(b+1), rows))
	}
	_, err := f.reads.Exec("SET memory_limit = '64MiB'; SET temp_directory = ''; SET threads = 2")
	require.NoError(t, err)
	got, total, err := f.Query(ctx, Query{Limit: 100, Offset: 20000}, t0)
	require.NoError(t, err)
	require.EqualValues(t, 40000, total)
	require.Len(t, got, 100)
	require.True(t, strings.HasPrefix(got[0].Record, got[0].MsgID))
}

// The row cap can remove records before the end of their keep. The log says
// so, once an hour for each Rack.
func TestWriterReportsRecordsRemovedEarly(t *testing.T) {
	var out bytes.Buffer
	w := &Writer{MaxRows: 10, Log: slog.New(slog.NewTextHandler(&out, nil))}
	lines := func() int { return strings.Count(out.String(), "tap.store.max_rows") }
	w.warnEarly(t0, nil)
	require.Zero(t, lines())
	w.warnEarly(t0, map[string]int64{"rack-a": 3})
	w.warnEarly(t0.Add(time.Minute), map[string]int64{"rack-a": 3})
	require.Equal(t, 1, lines())
	w.warnEarly(t0.Add(2*time.Minute), map[string]int64{"rack-b": 3})
	require.Equal(t, 2, lines())
	w.warnEarly(t0.Add(time.Hour), map[string]int64{"rack-a": 3})
	require.Equal(t, 3, lines())
}
