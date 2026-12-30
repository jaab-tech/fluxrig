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
}

func (w *Writer) held() bool { return w.Held == nil || w.Held() }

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

// ackWait outlasts a batch and its writing, so the stream does not hand a
// record again while the holder still works on it.
func (w *Writer) ackWait() time.Duration { return 4 * w.BatchInterval }

func (w *Writer) lead(ctx context.Context) {
	cons, err := w.takeOver(ctx)
	if err != nil {
		w.Log.Warn("tap store: cannot open the consumer of the kept records", "stream", w.Stream, "error", err)
		return
	}
	w.Log.Info("tap store: this Mixer writes the kept tap records", "stream", w.Stream, "dir", w.Files.Dir())
	stop := ServePurges(w.JS.Conn(), w.Files, w.Log)
	defer stop()
	for ctx.Err() == nil && w.held() {
		w.batch(ctx, cons)
		w.sweep()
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

// batch reads for one batch interval and writes what it read.
func (w *Writer) batch(ctx context.Context, cons jetstream.Consumer) {
	var (
		rows  []Row
		first uint64
		last  jetstream.Msg
	)
	deadline := time.Now().Add(w.BatchInterval)
	for ctx.Err() == nil {
		wait := time.Until(deadline)
		if wait <= 0 {
			break
		}
		msgs, err := cons.Fetch(fetchSize, jetstream.FetchMaxWait(wait))
		if err != nil {
			w.Log.Debug("tap store: fetch failed", "error", err)
			select {
			case <-ctx.Done():
			case <-time.After(wait):
			}
			continue
		}
		for m := range msgs.Messages() {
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
	}
	if last == nil {
		return
	}
	if len(rows) > 0 {
		wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.BatchInterval)
		err := w.Files.Write(wctx, first, rows)
		cancel()
		if err != nil {
			// Not confirmed: the stream hands the batch again.
			w.Log.Warn("tap store: a batch was not written; it is read again", "first_seq", first, "rows", len(rows), "error", err)
			return
		}
	}
	if err := last.Ack(); err != nil {
		w.Log.Warn("tap store: cannot confirm a written batch; it is written again", "first_seq", first, "error", err)
	}
}

// sweep removes what expired and what is over the row cap, once a sweep
// interval.
func (w *Writer) sweep() {
	now := w.clock()
	if now.Sub(w.lastSweep) < w.SweepInterval {
		return
	}
	w.lastSweep = now
	files, rows, err := w.Files.Sweep(now, w.MaxRows)
	if err != nil {
		w.Log.Warn("tap store: the sweep failed", "error", err)
		return
	}
	if files > 0 {
		w.Log.Debug("tap store: removed expired or surplus records", "files", files, "rows", rows)
	}
}
