// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package record

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// Sink writes each seal outside the bus, for the "sink" capability: a bucket
// or object store that keeps the trail when the cluster does not.
type Sink interface {
	// PutSeal stores one seal under a key that names its first sequence. The
	// same seal written twice by two holders is a no-op the second time. An
	// object store never replaces another seal under its key.
	PutSeal(ctx context.Context, seal Seal, data []byte) error
}

// Sealer is the only writer of the chain. Run it while this Mixer holds the
// write lease; a sealer on a Mixer without the lease appends nothing.
type Sealer struct {
	Store    *Store
	Signer   ed25519.PrivateKey
	Interval time.Duration
	// MaxBatchBytes bounds one seal. Entries arrive in stream order and the
	// batch stops at the first entry that would pass the bound, so a seal is
	// never larger than the configured value plus one entry.
	MaxBatchBytes int
	// MaxBatchEntries bounds one seal by count, for a stream of tiny records.
	MaxBatchEntries int
	// Held reports whether this Mixer still holds the lease between two
	// batches. Required: a sealer that cannot tell would keep writing after
	// losing the lease, and two chains would diverge.
	Held func() bool
	Sink Sink
	// SinkHead reads the newest seal the sink holds, and false when it holds
	// none. The sealer compares it with the trail before its first seal: a
	// sink ahead of the trail, or with another seal at the same index, means
	// the trail was lost or cut, and sealing would start a second chain in the
	// same place. Nil for a sink that cannot be read back, such as OTLP.
	SinkHead        func(ctx context.Context) (Seal, bool, error)
	Checkpoint      SinkCheckpoint
	SinkID          string
	TrustedSigners  []string
	Log             *slog.Logger
	Metrics         *Metrics
	sinkMu          sync.Mutex
	sinkInitialized bool
	sinkThrough     uint64
	sinkHash        string
	sinkLastSeq     uint64
}

// Run seals on every tick until ctx ends.
func (s *Sealer) Run(ctx context.Context) {
	if s.Interval <= 0 {
		s.Interval = time.Minute
	}
	t := time.NewTicker(s.Interval)
	defer t.Stop()
	if s.Sink != nil && s.holder() {
		if err := s.syncSink(ctx); err != nil {
			s.log().Error("record: sync the external sink at startup", "error", err)
		}
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if !s.holder() {
				continue
			}
			// One batch per tick is enough: the interval bounds the chain's
			// growth, and the next tick carries the rest.
			if err := s.SealOnce(ctx); err != nil && !errors.Is(err, ErrNothingToSeal) {
				if s.Metrics != nil {
					s.Metrics.SealFailed()
				}
				s.log().Error("record: seal failed", "error", err)
			}
		}
	}
}

// ErrNothingToSeal reports a tick with no new records, which is the normal
// case on a quiet Mixer and not an error an operator should see.
var ErrNothingToSeal = errors.New("record: nothing to seal")

// SealOnce appends at most one seal for the records that arrived since the
// last one. It is safe to call again after a crash: the next batch starts
// after the last seal's LastSeq, so a range is never sealed twice.
func (s *Sealer) SealOnce(ctx context.Context) error {
	if len(s.Signer) != ed25519.PrivateKeySize {
		return ErrNoSigner
	}
	if !s.holder() {
		return nil
	}
	if err := s.syncSink(ctx); err != nil {
		return err
	}

	last, ok, err := s.Store.LastSeal(ctx)
	if err != nil {
		return err
	}
	prev, index := ZeroHash, uint64(1)
	from := uint64(1)
	if ok {
		prev = last.Hash
		index = last.Index + 1
		from = last.LastSeq + 1
	}

	maxBytes := s.MaxBatchBytes
	if maxBytes <= 0 {
		maxBytes = 1 << 20
	}
	maxEntries := s.MaxBatchEntries
	if maxEntries <= 0 {
		maxEntries = 1000
	}
	var seal Seal
	var encoded []byte
	var rejectedInBatch int
	for {
		// JSON stores byte payloads as base64 and adds the seal header. Read a
		// conservative raw-data budget, then check the exact encoded size below.
		rawBudget := maxBytes * 2 / 3
		if rawBudget < 1 {
			rawBudget = 1
		}
		entries, missing, lastSeq, rejected, readErr := s.Store.ReadBatch(ctx, from, rawBudget, maxEntries)
		if readErr != nil {
			return readErr
		}
		rejectedInBatch = rejected
		if len(entries) == 0 && len(missing) == 0 {
			return ErrNothingToSeal
		}
		seal, err = BuildSeal(index, prev, entries, missing, from, lastSeq, s.Signer)
		if err != nil {
			return err
		}
		encoded, err = seal.Marshal()
		if err != nil {
			return err
		}
		if len(encoded) <= maxBytes {
			break
		}
		if maxEntries <= 1 || len(entries) <= 1 {
			return fmt.Errorf("record: one seal entry encodes to %d bytes, above record.seal_max_bytes %d", len(encoded), maxBytes)
		}
		maxEntries /= 2
	}
	if err := s.Store.AppendSeal(ctx, seal); err != nil {
		return err
	}
	if s.Metrics != nil {
		s.Metrics.Seal(seal.Count)
		s.Metrics.Rejected(rejectedInBatch)
	}
	s.log().Info("record: sealed a batch", "index", seal.Index, "entries", seal.Count,
		"first_seq", seal.FirstSeq, "last_seq", seal.LastSeq, "missing", len(seal.Missing))

	if err := s.syncSink(ctx); err != nil {
		return err
	}
	return nil
}

// syncSink copies any seals that the external sink has not taken yet. It runs
// on startup and every sealing tick. If a request fails, it leaves the
// watermark before that seal and retries on the next tick. A restart starts at
// zero and replays the chain: S3, NATS and local find each seal they already
// hold and leave it. OTLP has no such check, so a lost response can deliver one
// seal twice.
//
// Until the sink head matches the trail, syncSink returns an error, and
// SealOnce seals nothing. It reads the head again on each tick, so a sink that
// was unreachable at start does not stop the trail for good.
func (s *Sealer) syncSink(ctx context.Context) error {
	if s.Sink == nil || s.Checkpoint == nil || s.SinkID == "" {
		return nil
	}
	s.sinkMu.Lock()
	defer s.sinkMu.Unlock()
	if !s.sinkInitialized {
		if err := s.checkSinkHead(ctx); err != nil {
			return err
		}
		index, lastSeq, hash, found, err := s.Checkpoint.LoadRecordSinkCheckpoint(ctx, s.SinkID)
		if err != nil {
			return fmt.Errorf("record: load sink checkpoint: %w", err)
		}
		if found {
			if index > uint64(^uint(0)>>1) {
				return fmt.Errorf("record: checkpoint index %d cannot be read on this platform", index)
			}
			verifier := NewChainVerifier(s.TrustedSigners)
			var last Seal
			var seen uint64
			err = s.Store.WalkSealsThrough(ctx, index, func(seal Seal) error {
				seen++
				last = seal
				return verifier.Add(seal)
			})
			if err != nil {
				return fmt.Errorf("record: verify sink checkpoint prefix: %w", err)
			}
			if seen != index {
				return fmt.Errorf("record: sink checkpoint %d is ahead of the seal stream, which has %d seals", index, seen)
			}
			if _, err := verifier.Finish(); err != nil {
				return fmt.Errorf("record: verify sink checkpoint prefix: %w", err)
			}
			if last.Hash != hash || last.LastSeq != lastSeq {
				return fmt.Errorf("record: sink checkpoint does not match seal %d", index)
			}
			s.sinkThrough, s.sinkHash, s.sinkLastSeq = index, hash, lastSeq
		}
		s.sinkInitialized = true
	}
	last, ok, err := s.Store.LastSeal(ctx)
	if err != nil || !ok || last.Index <= s.sinkThrough {
		return err
	}
	for index := s.sinkThrough + 1; index <= last.Index; index++ {
		seal, err := s.Store.SealAt(ctx, index)
		if err != nil {
			return err
		}
		verifyErr := VerifyContinuation([]Seal{seal}, index, s.sinkHash, s.sinkLastSeq)
		if verifyErr != nil {
			return fmt.Errorf("record: seal %d does not verify before sink copy: %w", index, verifyErr)
		}
		data, err := seal.Marshal()
		if err != nil {
			return err
		}
		if err := s.Sink.PutSeal(ctx, seal, data); err != nil {
			if s.Metrics != nil {
				s.Metrics.SinkFailed()
			}
			s.log().Warn("record: the sink did not take a seal; it will retry", "index", seal.Index, "error", err)
			return nil // checkpoint stays before this seal, so the next tick retries it
		}
		if err := s.Checkpoint.SaveRecordSinkCheckpoint(ctx, s.SinkID, seal.Index, seal.LastSeq, seal.Hash); err != nil {
			return fmt.Errorf("record: save the sink checkpoint for seal %d: %w", seal.Index, err)
		}
		s.sinkThrough, s.sinkHash, s.sinkLastSeq = seal.Index, seal.Hash, seal.LastSeq
	}
	return nil
}

// checkSinkHead refuses to go on when the sink holds a seal the trail does
// not: past the trail's end, or another seal at the same index. An empty
// trail with a sink that holds seals is the case a lost JetStream store makes.
func (s *Sealer) checkSinkHead(ctx context.Context) error {
	if s.SinkHead == nil {
		return nil
	}
	head, found, err := s.SinkHead(ctx)
	if err != nil {
		return fmt.Errorf("record: read the sink head before sealing: %w", err)
	}
	if !found {
		return nil
	}
	last, ok, err := s.Store.LastSeal(ctx)
	if err != nil {
		return err
	}
	var localLast uint64
	hashes := map[uint64]string{}
	if ok {
		localLast = last.Index
		if head.Index <= last.Index {
			seal, err := s.Store.SealAt(ctx, head.Index)
			if err != nil {
				return err
			}
			hashes[head.Index] = seal.Hash
		}
	}
	if err := CheckSinkHead(hashes, localLast, head, s.TrustedSigners); err != nil {
		if s.Metrics != nil {
			s.Metrics.SinkMismatch()
		}
		return fmt.Errorf("record: not sealing, the sink does not match the trail (set a new record.sink_prefix to start a new chain and keep the old one): %w", err)
	}
	return nil
}

// holder reports whether the sealer may write. A nil Held is a configuration
// error rather than "always allowed": sealing without the lease is exactly the
// divergence this type exists to prevent.
func (s *Sealer) holder() bool {
	return s.Held != nil && s.Held()
}

func (s *Sealer) log() *slog.Logger {
	if s.Log != nil {
		return s.Log
	}
	return slog.Default()
}
