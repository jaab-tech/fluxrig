// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package tapstore

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The histogram counts what a query would return, by interval, oldest first,
// and leaves out the intervals with nothing.
func TestHistogramCountsByInterval(t *testing.T) {
	f := storeOf(t)
	ctx := context.Background()
	now := t0.Add(10 * time.Minute) // m4 has expired

	got, err := f.Histogram(ctx, Query{Rack: "rack-a", Gear: "enc", Port: "out"}, time.Minute, now)
	require.NoError(t, err)
	require.Equal(t, []Bucket{
		{At: t0, Count: 1}, {At: t0.Add(time.Minute), Count: 1}, {At: t0.Add(2 * time.Minute), Count: 1}, {At: t0.Add(time.Hour), Count: 1},
	}, got)

	got, err = f.Histogram(ctx, Query{Rack: "rack-a", MaskedOnly: true}, time.Hour, now)
	require.NoError(t, err)
	hour := t0.Truncate(time.Hour) // an interval starts on a multiple of its width
	require.Equal(t, []Bucket{{At: hour, Count: 2}, {At: hour.Add(time.Hour), Count: 1}}, got, "a read session does not count the clear record")

	_, err = f.Histogram(ctx, Query{}, time.Millisecond, now)
	require.Error(t, err)
}
