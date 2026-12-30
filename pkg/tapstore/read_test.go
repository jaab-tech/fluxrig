// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package tapstore

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/tap"
)

func fullRow(t *testing.T, rack, gear, port string, rec tap.Record) Row {
	t.Helper()
	r, ok, err := RowOf(rack, gear, port, recordData(t, rec))
	require.NoError(t, err)
	require.True(t, ok)
	return r
}

// storeOf writes a small store: two Racks, two hours, one clear record and
// one record that expires early.
func storeOf(t *testing.T) *Files {
	t.Helper()
	f := openFiles(t)
	day := time.Hour.Milliseconds() * 24
	rec := func(id string, at time.Time, dir tap.Direction, mti string) tap.Record {
		return tap.Record{Time: at, MsgID: id, Direction: dir, MTI: mti, KeepMillis: day}
	}
	clear := rec("m3", t0.Add(2*time.Minute), tap.Out, "0200")
	clear.Clear = true
	short := rec("m4", t0.Add(3*time.Minute), tap.In, "0210")
	short.KeepMillis = time.Minute.Milliseconds()
	short.RequestID = "m1"
	require.NoError(t, f.Write(context.Background(), 1, []Row{
		fullRow(t, "rack-a", "enc", "out", rec("m1", t0, tap.Out, "0200")),
		fullRow(t, "rack-a", "enc", "out", rec("m2", t0.Add(time.Minute), tap.Out, "0400")),
		fullRow(t, "rack-a", "enc", "out", clear),
		fullRow(t, "rack-a", "enc", "out", short),
		fullRow(t, "rack-a", "enc", "out", rec("m5", t0.Add(time.Hour), tap.Out, "0200")),
		fullRow(t, "rack-b", "dec", "in", rec("m6", t0, tap.In, "0210")),
	}))
	return f
}

func ids(rows []Row) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = r.MsgID
	}
	return out
}

func TestQueryFiltersOrdersAndPages(t *testing.T) {
	f := storeOf(t)
	ctx := context.Background()
	now := t0.Add(10 * time.Minute) // m4 has expired

	rows, total, err := f.Query(ctx, Query{}, now)
	require.NoError(t, err)
	require.Equal(t, int64(5), total)
	require.Equal(t, []string{"m5", "m3", "m2", "m1", "m6"}[:3], ids(rows)[:3], "the newest first")

	rows, total, err = f.Query(ctx, Query{Rack: "rack-a", Gear: "enc", Oldest: true, Limit: 2, Offset: 1}, now)
	require.NoError(t, err)
	require.Equal(t, int64(4), total)
	require.Equal(t, []string{"m2", "m3"}, ids(rows))

	rows, _, err = f.Query(ctx, Query{Rack: "rack-a", MaskedOnly: true}, now)
	require.NoError(t, err)
	require.NotContains(t, ids(rows), "m3", "a read session gets no clear record")

	rows, _, err = f.Query(ctx, Query{From: t0.Add(time.Minute), To: t0.Add(time.Hour)}, now)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"m2", "m3"}, ids(rows), "From included, To not")

	rows, _, err = f.Query(ctx, Query{Message: "0200", Dir: "out", Rack: "rack-a"}, now)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"m1", "m3", "m5"}, ids(rows))

	rows, _, err = f.Query(ctx, Query{RequestID: "m1"}, t0)
	require.NoError(t, err)
	require.Equal(t, []string{"m4"}, ids(rows), "before it expires, the reply is found by its request")
	require.Contains(t, rows[0].Record, `"request_id":"m1"`)

	rows, _, err = f.Query(ctx, Query{Port: "in"}, now)
	require.NoError(t, err)
	require.Equal(t, []string{"m6"}, ids(rows), "the port filters")
	rows, total, err = f.Query(ctx, Query{Rack: "rack-c"}, now)
	require.NoError(t, err)
	require.Zero(t, total)
	require.Empty(t, rows)
}

func TestUsageCountsByRackAndGear(t *testing.T) {
	f := storeOf(t)
	usage, err := f.Usage(context.Background(), t0.Add(10*time.Minute))
	require.NoError(t, err)
	require.Len(t, usage, 2)
	a := usage[0]
	require.Equal(t, "rack-a", a.Rack)
	require.Equal(t, "out", a.Port)
	require.Equal(t, 2, a.Files, "one file for each hour")
	require.Equal(t, int64(4), a.Rows, "the expired record is not counted")
	require.Equal(t, t0, a.Oldest)
	require.Equal(t, t0.Add(time.Hour), a.Newest)
	require.Positive(t, a.Bytes)
	require.Equal(t, "rack-b", usage[1].Rack)
	require.Equal(t, "in", usage[1].Port)
}

func TestPurgeByRackGearAndBefore(t *testing.T) {
	ctx := context.Background()
	now := t0.Add(10 * time.Minute)

	f := storeOf(t)
	removed, err := f.Purge(ctx, Purge{Rack: "rack-a", Gear: "enc", Port: "in", Before: t0.Add(90 * time.Second)})
	require.NoError(t, err)
	require.Zero(t, removed, "enc has no records on its in port")
	removed, err = f.Purge(ctx, Purge{Rack: "rack-a", Gear: "enc", Port: "out", Before: t0.Add(90 * time.Second)})
	require.NoError(t, err)
	require.Equal(t, int64(2), removed, "m1 and m2, in a file that is written again")
	rows, _, err := f.Query(ctx, Query{Rack: "rack-a", Oldest: true}, t0)
	require.NoError(t, err)
	require.Equal(t, []string{"m3", "m4", "m5"}, ids(rows))
	usage, err := f.Usage(ctx, now)
	require.NoError(t, err)
	require.Equal(t, int64(1), usage[1].Rows, "rack-b is not touched")

	removed, err = f.Purge(ctx, Purge{Before: t0.Add(time.Hour)})
	require.NoError(t, err)
	require.Equal(t, int64(3), removed, "every whole hour before it: m3, m4 and m6")
	rows, _, err = f.Query(ctx, Query{}, now)
	require.NoError(t, err)
	require.Equal(t, []string{"m5"}, ids(rows))

	removed, err = f.Purge(ctx, Purge{})
	require.NoError(t, err)
	require.Equal(t, int64(1), removed)
	list, err := f.List()
	require.NoError(t, err)
	require.Empty(t, list)
}
