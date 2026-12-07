// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package record

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/nats-io/nats.go/jetstream"
)

// Store reads and appends to the two streams of the audit trail. It owns no
// connection: the caller passes the Mixer's JetStream, which the lease already
// fences for writes.
type Store struct {
	js          jetstream.JetStream
	stream      string
	sealStream  string
	sealSubject string
}

// NewStore binds a Store to a raw stream and a seal stream.
func NewStore(js jetstream.JetStream, stream, sealStream, sealSubject string) *Store {
	return &Store{js: js, stream: stream, sealStream: sealStream, sealSubject: sealSubject}
}

// RawInfo is the state of the raw stream the sealer needs: the last sequence
// it holds and how much of it has expired.
type RawInfo struct {
	FirstSeq uint64
	LastSeq  uint64
	Messages uint64
}

// Raw returns the state of the raw stream.
func (s *Store) Raw(ctx context.Context) (RawInfo, error) {
	st, err := s.js.Stream(ctx, s.stream)
	if err != nil {
		return RawInfo{}, fmt.Errorf("record: open the stream %q: %w", s.stream, err)
	}
	info, err := st.Info(ctx)
	if err != nil {
		return RawInfo{}, fmt.Errorf("record: read the state of %q: %w", s.stream, err)
	}
	return RawInfo{FirstSeq: info.State.FirstSeq, LastSeq: info.State.LastSeq, Messages: info.State.Msgs}, nil
}

// ReadBatch returns the entries from the sequence from onward, in order, until
// the batch reaches maxBytes or maxEntries. It always takes at least one entry.
// lastSeq is the last sequence the batch examined, missing ones included, so
// the caller starts the next batch after it. A sequence that retention removed
// is reported in missing instead of failing the batch: the seal states the gap,
// so a reader sees it rather than a chain that silently skips. Any other error
// is returned.
//
// A record that is not one JSON object is not sealed. Its sequence goes into
// missing like a removed one, and rejected counts them, so the seal says what
// the trail did not keep and the Mixer can count it (CCC.Logging.CN10).
func (s *Store) ReadBatch(ctx context.Context, from uint64, maxBytes, maxEntries int) (entries []Entry, missing []SequenceRange, lastSeq uint64, rejected int, err error) {
	st, err := s.js.Stream(ctx, s.stream)
	if err != nil {
		return nil, nil, 0, 0, fmt.Errorf("record: open the stream %q: %w", s.stream, err)
	}
	info, err := st.Info(ctx)
	if err != nil {
		return nil, nil, 0, 0, fmt.Errorf("record: read the state of %q: %w", s.stream, err)
	}
	if from == 0 {
		from = 1
	}
	if info.State.LastSeq < from {
		return nil, nil, from - 1, 0, nil
	}
	if maxEntries <= 0 {
		maxEntries = 1000
	}
	if maxBytes <= 0 {
		maxBytes = 1 << 20
	}

	var size int
	lastSeq = from - 1
	seq := from
	// NATS reports the oldest sequence still in the stream. Compress the
	// expired prefix into one range instead of issuing one lookup per lost
	// sequence. This also makes a first seal after a long outage bounded.
	if info.State.FirstSeq > seq {
		missing = append(missing, SequenceRange{From: seq, To: info.State.FirstSeq - 1})
		lastSeq = info.State.FirstSeq - 1
		seq = info.State.FirstSeq
	}
	for ; seq <= info.State.LastSeq; seq++ {
		msg, gerr := st.GetMsg(ctx, seq)
		if gerr != nil {
			if errors.Is(gerr, jetstream.ErrMsgNotFound) {
				missing = appendMissing(missing, seq)
				lastSeq = seq
				continue
			}
			return nil, nil, 0, 0, fmt.Errorf("record: read sequence %d of %q: %w", seq, s.stream, gerr)
		}
		if !Recordable(msg.Data) {
			rejected++
			missing = appendMissing(missing, seq)
			lastSeq = seq
			continue
		}
		// Data is base64 in JSON seals. Reserve room for that expansion, the
		// subject and the per-entry fields. The sealer checks the exact encoded
		// size before it appends the seal.
		estimated := len(msg.Data)*4/3 + len(msg.Subject) + 128
		if len(entries) > 0 && (len(entries) >= maxEntries || size+estimated > maxBytes) {
			break
		}
		entries = append(entries, Entry{
			Subject: msg.Subject,
			Seq:     msg.Sequence,
			Time:    msg.Time.UTC(),
			Data:    msg.Data,
		})
		size += estimated
		lastSeq = seq
	}
	return entries, missing, lastSeq, rejected, nil
}

// appendMissing adds seq to the missing ranges, extending the last range when
// seq follows it, so a run of lost or rejected sequences is one range.
func appendMissing(missing []SequenceRange, seq uint64) []SequenceRange {
	if len(missing) > 0 && missing[len(missing)-1].To+1 == seq {
		missing[len(missing)-1].To = seq
		return missing
	}
	return append(missing, SequenceRange{From: seq, To: seq})
}

// Recordable reports whether a raw record is one JSON object, the shape a reader
// can take as a single structured entry.
func Recordable(data []byte) bool {
	trimmed := bytes.TrimSpace(data)
	return len(trimmed) > 0 && trimmed[0] == '{' && json.Valid(trimmed)
}

// LastSeal returns the last seal of the chain, and false when the chain is
// empty. It reads the seal stream by subject, so a seal stream that also holds
// other subjects still answers with the chain's tip.
func (s *Store) LastSeal(ctx context.Context) (Seal, bool, error) {
	st, err := s.js.Stream(ctx, s.sealStream)
	if err != nil {
		return Seal{}, false, fmt.Errorf("record: open the seal stream %q: %w", s.sealStream, err)
	}
	msg, err := st.GetLastMsgForSubject(ctx, s.sealSubject)
	if err != nil {
		if errors.Is(err, jetstream.ErrMsgNotFound) || errors.Is(err, jetstream.ErrNoMessages) {
			return Seal{}, false, nil
		}
		return Seal{}, false, fmt.Errorf("record: read the last seal: %w", err)
	}
	seal, err := UnmarshalSeal(msg.Data)
	if err != nil {
		return Seal{}, false, err
	}
	return seal, true, nil
}

// SealAt reads one seal by its chain index. The seal stream must contain only
// seal messages on the configured subject, so stream sequence and chain index
// are the same. If they diverge, the method refuses instead of copying an
// unrelated message to a sink.
func (s *Store) SealAt(ctx context.Context, index uint64) (Seal, error) {
	st, err := s.js.Stream(ctx, s.sealStream)
	if err != nil {
		return Seal{}, fmt.Errorf("record: open the seal stream %q: %w", s.sealStream, err)
	}
	msg, err := st.GetMsg(ctx, index)
	if err != nil {
		return Seal{}, fmt.Errorf("record: read seal at index %d: %w", index, err)
	}
	if msg.Subject != s.sealSubject {
		return Seal{}, fmt.Errorf("record: stream sequence %d has subject %q, want %q", index, msg.Subject, s.sealSubject)
	}
	seal, err := UnmarshalSeal(msg.Data)
	if err != nil {
		return Seal{}, err
	}
	if seal.Index != index {
		return Seal{}, fmt.Errorf("record: stream sequence %d carries seal index %d", index, seal.Index)
	}
	return seal, nil
}

// AppendSeal writes one seal to the seal stream. The seal stream is
// append-only: this package never updates or deletes a seal.
func (s *Store) AppendSeal(ctx context.Context, seal Seal) error {
	data, err := seal.Marshal()
	if err != nil {
		return err
	}
	if _, err := s.js.Publish(ctx, s.sealSubject, data); err != nil {
		return fmt.Errorf("record: append seal %d: %w", seal.Index, err)
	}
	return nil
}

// Seals returns the whole chain, oldest first. maxSeals bounds the read, so a
// caller cannot pull a chain that does not fit in memory by accident; 0 reads
// every seal the stream holds.
func (s *Store) Seals(ctx context.Context, maxSeals int) ([]Seal, error) {
	st, err := s.js.Stream(ctx, s.sealStream)
	if err != nil {
		return nil, fmt.Errorf("record: open the seal stream %q: %w", s.sealStream, err)
	}
	info, err := st.Info(ctx)
	if err != nil {
		return nil, fmt.Errorf("record: read the state of %q: %w", s.sealStream, err)
	}
	if info.State.Msgs == 0 {
		return nil, nil
	}
	out := make([]Seal, 0, info.State.Msgs)
	for seq := info.State.FirstSeq; seq <= info.State.LastSeq; seq++ {
		if maxSeals > 0 && len(out) >= maxSeals {
			break
		}
		msg, err := st.GetMsg(ctx, seq)
		if err != nil {
			if errors.Is(err, jetstream.ErrMsgNotFound) {
				// A seal stream whose middle was deleted is a broken chain.
				// Stop and let verification report where it ends.
				break
			}
			return nil, fmt.Errorf("record: read seal at sequence %d: %w", seq, err)
		}
		seal, err := UnmarshalSeal(msg.Data)
		if err != nil {
			return nil, fmt.Errorf("record: seal at sequence %d: %w", seq, err)
		}
		out = append(out, seal)
	}
	return out, nil
}

// WalkSeals reads each seal in stream order and calls visit before it reads the
// next one. It keeps only one seal in memory. A missing stream sequence is a
// broken chain, not an empty slot to skip.
func (s *Store) WalkSeals(ctx context.Context, visit func(Seal) error) error {
	return s.WalkSealsThrough(ctx, 0, visit)
}

// WalkSealsThrough reads only the prefix ending at through. Zero reads the
// whole chain. It keeps one seal in memory and stops at the named index.
func (s *Store) WalkSealsThrough(ctx context.Context, through uint64, visit func(Seal) error) error {
	st, err := s.js.Stream(ctx, s.sealStream)
	if err != nil {
		return fmt.Errorf("record: open the seal stream %q: %w", s.sealStream, err)
	}
	info, err := st.Info(ctx)
	if err != nil {
		return fmt.Errorf("record: read the state of %q: %w", s.sealStream, err)
	}
	if info.State.Msgs == 0 {
		return nil
	}
	last := info.State.LastSeq
	if through > 0 && through < last {
		last = through
	}
	for seq := info.State.FirstSeq; seq <= last; seq++ {
		msg, err := st.GetMsg(ctx, seq)
		if err != nil {
			if errors.Is(err, jetstream.ErrMsgNotFound) {
				return fmt.Errorf("%w: seal stream sequence %d is missing", ErrInvalidChain, seq)
			}
			return fmt.Errorf("record: read seal stream sequence %d: %w", seq, err)
		}
		if msg.Subject != s.sealSubject {
			return fmt.Errorf("%w: seal stream sequence %d has unexpected subject %q", ErrInvalidChain, seq, msg.Subject)
		}
		seal, err := UnmarshalSeal(msg.Data)
		if err != nil {
			return fmt.Errorf("record: seal stream sequence %d: %w", seq, err)
		}
		if err := visit(seal); err != nil {
			return err
		}
	}
	return nil
}
