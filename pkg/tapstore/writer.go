// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package tapstore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/jaab-tech/fluxrig/pkg/tap"
)

// Durable names the consumer of the stream of kept records. Every Mixer uses
// the same one, so a new lease holder goes on from the last batch the
// previous one confirmed.
const Durable = "fluxrig_tap_store"

// fetchSize is how many records one fetch asks for.
const fetchSize = 500

// maxBatch and maxBatchBytes end a batch before its interval does, so what the
// Mixer holds of one is bounded. The next batch starts at once.
const (
	maxBatch      = 10000
	maxBatchBytes = 32 << 20
)

// Writer reads the stream of kept records on the Mixer that holds the lease,
// and writes them in batches. A batch is confirmed to the stream only once its
// files are written, so a Mixer that stops loses nothing: the next holder
// writes the batch again, and its files replace their own copies.
type Writer struct {
	JS     jetstream.JetStream
	Stream string
	Files  *Files
	// Held reports whether this Mixer holds the lease. Nil means it always
	// does: the only Mixer.
	Held          func() bool
	BatchInterval time.Duration
	SweepInterval time.Duration
	// LeaseCheck is how often a Mixer without the lease looks again.
	LeaseCheck time.Duration
	MaxRows    int64
	Log        *slog.Logger

	now       func() time.Time
	lastSweep time.Time
	limit     int  // records in one batch; 0 takes maxBatch
	full      bool // the last batch ended at a limit, so more is waiting
	// confirmed is what the stream had confirmed at the sweep before: long
	// enough ago that a restart does not go back past it.
	confirmed uint64
	early     map[string]time.Time // when each Rack over the row cap was reported
}

func (w *Writer) held() bool { return w.Held == nil || w.Held() }

func (w *Writer) batchLimit() int {
	if w.limit > 0 {
		return w.limit
	}
	return maxBatch
}

func (w *Writer) clock() time.Time {
	if w.now != nil {
		return w.now()
	}
	return time.Now()
}

// Run serves until ctx ends: it writes while this Mixer holds the lease, and
// waits while it does not.
func (w *Writer) Run(ctx context.Context) {
	for ctx.Err() == nil {
		if w.held() {
			w.lead(ctx)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(w.LeaseCheck):
		}
	}
}

// writeTimeout bounds the writing of one batch. A full batch on a slow disk
// can take longer than the interval, and one that runs out of time is read and
// written again from its start.
func (w *Writer) writeTimeout() time.Duration { return max(w.BatchInterval, 30*time.Second) }

// ackWait outlasts a batch and its writing, so the stream does not hand a
// record again while the holder still works on it.
func (w *Writer) ackWait() time.Duration { return 2 * (w.BatchInterval + w.writeTimeout()) }

func (w *Writer) lead(ctx context.Context) {
	cons, err := w.takeOver(ctx)
	if err != nil {
		w.Log.Warn("tap store: cannot open the consumer of the kept records", "stream", w.Stream, "error", err)
		return
	}
	w.Log.Info("tap store: this Mixer writes the kept tap records", "stream", w.Stream, "dir", w.Files.Dir())
	stop := ServePurges(w.JS.Conn(), w.Files, w.Log)
	defer stop()
	w.full = true // what waits from before is read at once
	w.confirmed = 0
	for w.pause(ctx) {
		if !w.batch(ctx, cons) {
			// The confirmation of the next batch would confirm this one too
			// (AckAll). Opening the consumer again starts at this batch.
			return
		}
		w.sweep(ctx, cons)
	}
}

// takeOver opens the consumer from the first record no holder confirmed. A
// holder that stopped leaves its batch delivered and not confirmed; with
// AckAll, the next holder's first confirmation would confirm that batch too,
// and it would never be written. Recreating the consumer from the ack floor
// hands every record not confirmed again, in order.
func (w *Writer) takeOver(ctx context.Context) (jetstream.Consumer, error) {
	cfg := jetstream.ConsumerConfig{
		Durable:       Durable,
		AckPolicy:     jetstream.AckAllPolicy,
		AckWait:       w.ackWait(),
		DeliverPolicy: jetstream.DeliverAllPolicy,
		// A batch is confirmed as a whole at its end. With the server's
		// default of 1000 a batch stopped there and waited out its interval:
		// 200 records a second, whatever arrived.
		MaxAckPending: w.batchLimit(),
	}
	old, err := w.JS.Consumer(ctx, w.Stream, Durable)
	switch {
	case err == nil:
		start := old.CachedInfo().AckFloor.Stream + 1
		if err = w.JS.DeleteConsumer(ctx, w.Stream, Durable); err != nil && !errors.Is(err, jetstream.ErrConsumerNotFound) {
			return nil, fmt.Errorf("reset the consumer: %w", err)
		}
		cfg.DeliverPolicy, cfg.OptStartSeq = jetstream.DeliverByStartSequencePolicy, start
	case !errors.Is(err, jetstream.ErrConsumerNotFound):
		return nil, err
	}
	return w.JS.CreateConsumer(ctx, w.Stream, cfg)
}

// pause waits out one batch interval, unless the last batch was full: then
// more is waiting. It reports whether this Mixer still writes the records.
func (w *Writer) pause(ctx context.Context) bool {
	if w.full {
		return ctx.Err() == nil && w.held()
	}
	select {
	case <-ctx.Done():
		return false
	case <-time.After(w.BatchInterval):
		return w.held()
	}
}

// batch reads what the stream holds and writes it. It returns false when what
// it read was not written, and must be read again. It reads only what is
// there: a fetch that waits for records has the server hand them over one by
// one as they come, which costs far more than the same records together.
func (w *Writer) batch(ctx context.Context, cons jetstream.Consumer) bool {
	w.full = false
	var (
		rows        []Row
		first       uint64
		last        jetstream.Msg
		read, bytes int
	)
	for more := true; more && ctx.Err() == nil; {
		if read >= w.batchLimit() || bytes >= maxBatchBytes {
			w.full = true
			break
		}
		want := min(fetchSize, w.batchLimit()-read)
		before := read
		msgs, err := cons.FetchNoWait(want)
		if err != nil {
			w.Log.Debug("tap store: fetch failed", "error", err)
			break
		}
		for m := range msgs.Messages() {
			read++
			bytes += len(m.Data())
			meta, errMeta := m.Metadata()
			if errMeta != nil {
				continue
			}
			if first == 0 {
				first = meta.Sequence.Stream
			}
			last = m
			rack, gear, port, ok := tap.ParseKeepSubject(m.Subject())
			if !ok {
				w.Log.Warn("tap store: a record on an unexpected subject is skipped", "subject", m.Subject())
				continue
			}
			row, keep, errRow := RowOf(rack, gear, port, m.Data())
			if errRow != nil {
				w.Log.Warn("tap store: a record does not decode, it is skipped", "seq", meta.Sequence.Stream, "error", errRow)
				continue
			}
			if keep {
				rows = append(rows, row)
			}
		}
		more = read-before == want
	}
	if last == nil {
		return true
	}
	if len(rows) > 0 {
		wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.writeTimeout())
		err := w.Files.Write(wctx, first, rows)
		cancel()
		if err != nil {
			// Not confirmed: the stream hands the batch again.
			w.Log.Warn("tap store: a batch was not written; it is read again", "first_seq", first, "rows", len(rows), "error", err)
			return false
		}
	}
	if err := last.Ack(); err != nil {
		w.Log.Warn("tap store: cannot confirm a written batch; it is written again", "first_seq", first, "error", err)
	}
	return true
}

// earlyEvery is how often a Rack over the row cap is reported again.
const earlyEvery = time.Hour

// warnEarly reports the Racks whose records go before the end of their keep:
// the scenario asks for a time that the row cap does not allow.
func (w *Writer) warnEarly(now time.Time, early map[string]int64) {
	for rack, rows := range early {
		if last, ok := w.early[rack]; ok && now.Sub(last) < earlyEvery {
			continue
		}
		if w.early == nil {
			w.early = map[string]time.Time{}
		}
		w.early[rack] = now
		w.Log.Warn("tap store: a Rack is over tap.store.max_rows, so its oldest records go before the end of their keep",
			"rack", rack, "max_rows", w.MaxRows, "removed", rows)
	}
}

// sweep removes what expired and what is over the row cap, and joins small
// files, once a sweep interval.
func (w *Writer) sweep(ctx context.Context, cons jetstream.Consumer) {
	now := w.clock()
	if now.Sub(w.lastSweep) < w.SweepInterval {
		return
	}
	w.lastSweep = now
	swept, err := w.Files.Sweep(now, w.MaxRows)
	if err != nil {
		w.Log.Warn("tap store: the sweep failed", "error", err)
		return
	}
	if swept.Files > 0 {
		w.Log.Debug("tap store: removed expired or surplus records", "files", swept.Files, "rows", swept.Rows)
	}
	w.warnEarly(now, swept.Early)
	if w.confirmed > 0 {
		joined, errMerge := w.Files.Merge(ctx, now, w.confirmed, w.MaxRows)
		if errMerge != nil && ctx.Err() == nil {
			w.Log.Warn("tap store: small files were not joined, searches stay slower", "error", errMerge)
		}
		if joined > 0 {
			w.Log.Debug("tap store: joined small files", "files", joined)
		}
	}
	if info, errInfo := cons.Info(ctx); errInfo == nil {
		w.confirmed = info.AckFloor.Stream
	}
}
