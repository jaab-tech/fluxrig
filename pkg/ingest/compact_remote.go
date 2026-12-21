// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package ingest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/jaab-tech/fluxrig/pkg/store/duckdb"
)

// compactedInfix marks the merged file of an hour of a shared store:
// <kind>_compacted_<first>-<last>.parquet, where first and last are the
// lowest and highest batch sequences it holds.
const compactedInfix = "_compacted_"

// remoteFile is what the name of a file of a shared store says.
type remoteFile struct {
	first, last uint64
	compacted   bool
}

// parseRemoteName reads a file name of a shared store, stored or local:
// <kind>_<seq>.parquet, <kind>_compacted_<first>-<last>.parquet, either one
// with a tag before the extension. ok is false for any other name.
func parseRemoteName(name string) (remoteFile, bool) {
	base := strings.TrimSuffix(path.Base(filepath.ToSlash(name)), ".parquet")
	if i := strings.IndexByte(base, '.'); i >= 0 {
		base = base[:i]
	}
	if i := strings.Index(base, compactedInfix); i >= 0 {
		lo, hi, found := strings.Cut(base[i+len(compactedInfix):], "-")
		if !found {
			return remoteFile{}, false
		}
		first, err1 := strconv.ParseUint(lo, 10, 64)
		last, err2 := strconv.ParseUint(hi, 10, 64)
		if err1 != nil || err2 != nil || first > last {
			return remoteFile{}, false
		}
		return remoteFile{first: first, last: last, compacted: true}, true
	}
	i := strings.LastIndexByte(base, '_')
	if i < 0 {
		return remoteFile{}, false
	}
	seq, err := strconv.ParseUint(base[i+1:], 10, 64)
	if err != nil {
		return remoteFile{}, false
	}
	return remoteFile{first: seq, last: seq}, true
}

// compactedName is the key name of the merged file of kind for a range.
func compactedName(kind string, first, last uint64) string {
	return fmt.Sprintf("%s%s%020d-%020d.parquet", kind, compactedInfix, first, last)
}

// liveObjects applies the reading rule of a shared store to the listing of one
// hour: a batch file whose sequence is in the range of a merged file is not
// read, and neither is a merged file whose range another merged file
// contains. It returns the files to read and the ones the rule drops. A name
// that does not parse is read, as before merged files existed.
func liveObjects(objs []RemoteObject) (live, covered []RemoteObject) {
	var ranges []remoteFile
	for _, o := range objs {
		if f, ok := parseRemoteName(o.Key); ok && f.compacted {
			ranges = append(ranges, f)
		}
	}
	for _, o := range objs {
		f, ok := parseRemoteName(o.Key)
		if ok && coveredBy(f, ranges) {
			covered = append(covered, o)
			continue
		}
		live = append(live, o)
	}
	return live, covered
}

// coveredBy reports whether a merged range other than f itself holds f.
func coveredBy(f remoteFile, ranges []remoteFile) bool {
	for _, r := range ranges {
		if r == f {
			continue
		}
		if r.first <= f.first && f.last <= r.last {
			return true
		}
	}
	return false
}

// compactWindow is how far past the settled hours a new holder looks for
// hours to merge. Older hours keep their batch files until retention.
const compactWindow = 24 * time.Hour

// RemoteCompactor merges, on the lease holder, the batch files of each
// settled hour of a shared store into one file per kind. Every reader
// applies the rule of liveObjects, so the order of the put and the deletes
// does not matter: from the moment the merged file is listed, the batches it
// holds are not read.
type RemoteCompactor struct {
	Remote Remote
	// Store runs the merge.
	Store *duckdb.Store
	// Dir is this Mixer's telemetry directory: the holder merges its own
	// copies where it has them, and fetches the rest.
	Dir string
	// Held reports whether this Mixer holds the write lease.
	Held func() bool
	// AckFloor is the last stream sequence the telemetry stream had
	// confirmed: an hour merges only when every batch of it is confirmed.
	AckFloor func(ctx context.Context) (uint64, error)
	Interval time.Duration
	Log      *slog.Logger

	done map[hourKind]bool // hours merged, or found with nothing to merge
}

type hourKind struct {
	hour time.Time
	kind string
}

// Run merges every Interval while this Mixer holds the lease, until ctx ends.
func (c *RemoteCompactor) Run(ctx context.Context) {
	ticker := time.NewTicker(c.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if !c.Held() {
			continue
		}
		if n, err := c.Pass(ctx, time.Now()); err != nil {
			c.Log.Warn("telemetry store: merging the files of settled hours failed; the next pass tries again", "merged", n, "error", err)
		} else if n > 0 {
			c.Log.Info("telemetry store: merged the files of settled hours", "hours", n)
		}
	}
}

// Pass merges the hours that settled in the compactWindow before now, and
// returns how many it merged.
func (c *RemoteCompactor) Pass(ctx context.Context, now time.Time) (int, error) {
	floor, err := c.AckFloor(ctx)
	if err != nil {
		return 0, fmt.Errorf("read the ack floor: %w", err)
	}
	if c.done == nil {
		c.done = map[hourKind]bool{}
	}
	last := now.UTC().Add(-settleAfter - time.Hour).Truncate(time.Hour)
	from := last.Add(-compactWindow)
	for k := range c.done {
		if k.hour.Before(from) {
			delete(c.done, k)
		}
	}
	merged := 0
	for h := from; !h.After(last); h = h.Add(time.Hour) {
		for _, kind := range []string{"logs", "metrics", "spans"} {
			k := hourKind{h, kind}
			if c.done[k] {
				continue
			}
			if !c.Held() || ctx.Err() != nil {
				return merged, ctx.Err()
			}
			prefix := kind + "/" + h.Format("2006/01/02/15") + "/"
			did, finished, errH := c.compactHour(ctx, kind, prefix, floor)
			if errH != nil {
				return merged, fmt.Errorf("%s: %w", strings.TrimSuffix(prefix, "/"), errH)
			}
			if did {
				merged++
			}
			if finished {
				c.done[k] = true
			}
		}
	}
	return merged, nil
}

// compactHour merges the files of one hour. did is true when it put a merged
// file; finished when the hour needs no more passes.
func (c *RemoteCompactor) compactHour(ctx context.Context, kind, prefix string, floor uint64) (did, finished bool, err error) {
	objs, err := c.Remote.List(ctx, prefix)
	if err != nil {
		return false, false, err
	}
	live, covered := liveObjects(objs)
	var first, last uint64
	for i, o := range live {
		f, ok := parseRemoteName(o.Key)
		if !ok {
			// Not a file this store wrote: the hour is left as it is.
			return false, true, nil
		}
		if f.last > floor {
			// A batch of the hour is not confirmed yet: a later pass.
			return false, false, nil
		}
		if i == 0 || f.first < first {
			first = f.first
		}
		if f.last > last {
			last = f.last
		}
	}
	if len(live) == 1 {
		if f, _ := parseRemoteName(live[0].Key); f.compacted {
			// Merged already: what is left is cleanup.
			return false, c.remove(ctx, covered) == nil, nil
		}
	}
	if len(live) < 2 {
		return false, true, nil
	}

	tmp, err := os.MkdirTemp("", "fluxrig-compact-")
	if err != nil {
		return false, false, err
	}
	defer func() { _ = os.RemoveAll(tmp) }()
	srcs := make([]string, 0, len(live))
	for i, o := range live {
		local := filepath.Join(c.Dir, filepath.FromSlash(taggedPath(o.Key, o.Tag)))
		if _, errStat := os.Stat(local); errStat == nil {
			srcs = append(srcs, local)
			continue
		}
		dst := filepath.Join(tmp, strconv.Itoa(i)+".parquet")
		if err = c.Remote.Get(ctx, o.Key, dst); err != nil {
			return false, false, fmt.Errorf("fetch %s: %w", o.Key, err)
		}
		srcs = append(srcs, dst)
	}
	merged := filepath.Join(tmp, "merged.parquet")
	if err = c.Store.MergeParquet(ctx, srcs, merged); err != nil {
		return false, false, fmt.Errorf("merge: %w", err)
	}
	if !c.Held() {
		return false, false, nil
	}
	key := prefix + compactedName(kind, first, last)
	if _, err = c.Remote.Put(ctx, key, merged); err != nil {
		return false, false, fmt.Errorf("store %s: %w", key, err)
	}
	var stale []RemoteObject
	for _, o := range append(live, covered...) {
		if o.Key != key {
			stale = append(stale, o)
		}
	}
	return true, c.remove(ctx, stale) == nil, nil
}

// remove deletes files the reading rule no longer reads. One that stays is
// not read, and the next pass or the retention removes it.
func (c *RemoteCompactor) remove(ctx context.Context, objs []RemoteObject) error {
	var first error
	for _, o := range objs {
		if !c.Held() {
			return errors.New("lease lost")
		}
		if err := c.Remote.Delete(ctx, o.Key); err != nil && !errors.Is(err, jetstream.ErrObjectNotFound) {
			c.Log.Warn("telemetry store: cannot remove a file a merged file replaces; it is not read", "key", o.Key, "error", err)
			if first == nil {
				first = err
			}
		}
	}
	return first
}
