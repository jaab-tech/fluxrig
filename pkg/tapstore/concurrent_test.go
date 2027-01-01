// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package tapstore

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/tap"
)

// A search that runs while files are replaced, cut and removed reads each
// record once, and never a file that is gone.
func TestSearchesWhileFilesAreReplaced(t *testing.T) {
	f := openFiles(t)
	ctx := context.Background()
	rows := func(port string, n int, keep time.Duration) []Row {
		out := make([]Row, n)
		for i := range out {
			out[i] = fullRow(t, "rack-a", "gw", port, tap.Record{
				Time: t0.Add(time.Duration(i) * time.Second), MsgID: fmt.Sprintf("m%03d", i), Direction: tap.In, KeepMillis: keep.Milliseconds(),
			})
		}
		return out
	}
	const n = 100
	// The two batches have the same records and another expiry, so each
	// replaces the file of the other under another name.
	batches := [][]Row{rows("in", n, time.Hour), rows("in", n, 2*time.Hour)}
	require.NoError(t, f.Write(ctx, 5000, batches[0]))
	// The other port is written, cut in two and swept.
	other := rows("out", n, time.Hour)
	now := t0.Add(5 * time.Minute)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				got, total, err := f.Query(ctx, Query{Port: "in", Limit: 1000}, now)
				if !assert.NoError(t, err) || !assert.EqualValues(t, n, total) || !assert.Len(t, got, n) {
					return
				}
				if _, err = f.Usage(ctx, now); !assert.NoError(t, err) {
					return
				}
				if _, err = f.Histogram(ctx, Query{}, time.Minute, now); !assert.NoError(t, err) {
					return
				}
			}
		})
	}
	for i := range 40 {
		require.NoError(t, f.Write(ctx, 5000, batches[(i+1)%2]))
		require.NoError(t, f.Write(ctx, 1, other))
		cut, err := f.Purge(ctx, Purge{Port: "out", Before: t0.Add(30 * time.Second)})
		require.NoError(t, err)
		require.EqualValues(t, 30, cut)
		if i%2 == 0 {
			_, err = f.Purge(ctx, Purge{Port: "out"})
		} else {
			_, err = f.Sweep(now, n) // over the cap: the oldest files go
		}
		require.NoError(t, err)
	}
	close(stop)
	wg.Wait()
}

// A write of new records does not wait for the searches that run.
func TestAWriteDoesNotWaitForASearch(t *testing.T) {
	f := storeOf(t)
	f.reading.RLock() // a search that does not end
	defer f.reading.RUnlock()
	done := make(chan error, 1)
	row := fullRow(t, "rack-a", "enc", "out", tap.Record{Time: t0, MsgID: "new", Direction: tap.Out, KeepMillis: 1000})
	go func() { done <- f.Write(context.Background(), 50, []Row{row}) }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the write waits for the search")
	}
}
