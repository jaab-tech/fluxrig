// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

// Package record keeps the audit trail of a Mixer: raw records that any
// producer writes to one stream, and sealed batches that the Mixer appends to
// a second one. A seal carries its entries, a hash chained to the previous
// seal, and an Ed25519 signature of that hash, so a reader without the private
// key can replay the chain and tell an altered entry from an intact one.
//
// The Mixer is the only writer of seals. It runs the sealer while it holds the
// registry write lease, so two Mixers never append to the same chain.
package record

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"
)

// Version is the seal format this package writes and reads.
const Version = 1

// domainSeparator keeps a seal hash from ever colliding with a digest, or with
// a hash this package may compute for another purpose later.
const domainSeparator = "fluxrig-record-seal-v1"

// ZeroHash is the previous hash of the first seal in a chain.
var ZeroHash = hex.EncodeToString(make([]byte, sha256.Size))

// Entry is one record as the stream stored it. Time and Seq come from the
// stream, not from the producer, so a producer cannot backdate or reorder an
// entry within the chain.
type Entry struct {
	Subject string    `json:"subject"`
	Seq     uint64    `json:"seq"`
	Time    time.Time `json:"time"`
	Data    []byte    `json:"data"`
}

// SequenceRange is a continuous range of raw-stream sequences that retention
// removed before the sealer could read them. A range uses inclusive bounds.
type SequenceRange struct {
	From uint64 `json:"from"`
	To   uint64 `json:"to"`
}

// Seal is one sealed batch. Entries travel inside it, so a query and a
// verification work after the raw stream has expired.
type Seal struct {
	Version   int       `json:"v"`
	Index     uint64    `json:"index"`
	FirstSeq  uint64    `json:"first_seq"`
	LastSeq   uint64    `json:"last_seq"`
	Count     int       `json:"count"`
	FirstTime time.Time `json:"first_time"`
	LastTime  time.Time `json:"last_time"`
	SealedAt  time.Time `json:"sealed_at"`
	// Missing lists ranges of stream sequences that retention removed before
	// the sealer could read them. An empty list means the batch is contiguous.
	Missing   []SequenceRange `json:"missing,omitempty"`
	Digest    string          `json:"digest"`
	PrevHash  string          `json:"prev_hash"`
	Hash      string          `json:"hash"`
	Signer    string          `json:"signer"`
	Signature string          `json:"signature"`
	Entries   []Entry         `json:"entries"`
}

// ErrEmptyBatch reports a seal with no entries, which BuildSeal refuses: an
// empty seal would chain a hash over nothing and hide the gap.
var ErrEmptyBatch = errors.New("record: refusing to seal a batch with no entries")

// ErrNoSigner reports a seal built or checked without an Ed25519 key.
var ErrNoSigner = errors.New("record: an Ed25519 key is required")

// ErrInvalidChain marks a seal that does not decode or verify. API readers map
// it to conflict, which is different from a NATS read error.
var ErrInvalidChain = errors.New("record: audit chain does not verify")

// BuildSeal turns a batch of entries into a signed seal that chains to prev.
// index is the position of the seal in the chain, starting at 1. The covered
// stream range is inclusive. It can include sequences in missing that retention
// removed before the sealer read them.
func BuildSeal(index uint64, prev string, entries []Entry, missing []SequenceRange, firstSeq, lastSeq uint64, signer ed25519.PrivateKey) (Seal, error) {
	if len(signer) != ed25519.PrivateKeySize {
		return Seal{}, ErrNoSigner
	}
	if len(entries) == 0 && len(missing) == 0 {
		return Seal{}, ErrEmptyBatch
	}
	if prev == "" {
		prev = ZeroHash
	}
	if firstSeq == 0 || lastSeq < firstSeq {
		return Seal{}, fmt.Errorf("record: invalid covered sequence range %d..%d", firstSeq, lastSeq)
	}
	if len(entries) > 0 && (firstSeq > entries[0].Seq || lastSeq < entries[len(entries)-1].Seq) {
		return Seal{}, fmt.Errorf("record: covered range %d..%d does not contain entries %d..%d", firstSeq, lastSeq, entries[0].Seq, entries[len(entries)-1].Seq)
	}
	if err := validateCoverage(firstSeq, lastSeq, entries, missing); err != nil {
		return Seal{}, err
	}

	now := time.Now().UTC()
	s := Seal{
		Version:  Version,
		Index:    index,
		FirstSeq: firstSeq,
		LastSeq:  lastSeq,
		Count:    len(entries),
		SealedAt: now,
		Missing:  missing,
		PrevHash: prev,
		Entries:  entries,
	}
	if len(entries) > 0 {
		s.FirstTime = entries[0].Time.UTC()
		s.LastTime = entries[len(entries)-1].Time.UTC()
	}
	s.Digest = Digest(entries)
	s.Hash = sealHash(s)
	s.Signer = hex.EncodeToString(signer.Public().(ed25519.PublicKey))
	s.Signature = hex.EncodeToString(ed25519.Sign(signer, mustHex(s.Hash)))

	return s, nil
}

// Digest is the hash of the entries of one batch, in stream order. Every
// length is written before its bytes, so two different batches cannot produce
// the same input to the hash.
func Digest(entries []Entry) string {
	h := sha256.New()
	var n [8]byte
	for _, e := range entries {
		binary.BigEndian.PutUint64(n[:], uint64(len(e.Subject)))
		h.Write(n[:])
		h.Write([]byte(e.Subject))
		binary.BigEndian.PutUint64(n[:], e.Seq)
		h.Write(n[:])
		binary.BigEndian.PutUint64(n[:], uint64(e.Time.UnixNano()))
		h.Write(n[:])
		binary.BigEndian.PutUint64(n[:], uint64(len(e.Data)))
		h.Write(n[:])
		h.Write(e.Data)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// sealHash binds the batch to its place in the chain. It covers only the
// facts a verifier recomputes, never the signature itself.
func sealHash(s Seal) string {
	h := sha256.New()
	h.Write([]byte(domainSeparator))
	var n [8]byte
	for _, v := range []uint64{
		uint64(s.Version), s.Index, s.FirstSeq, s.LastSeq,
		uint64(s.Count), uint64(s.FirstTime.UnixNano()), uint64(s.LastTime.UnixNano()), uint64(s.SealedAt.UnixNano()),
	} {
		binary.BigEndian.PutUint64(n[:], v)
		h.Write(n[:])
	}
	h.Write([]byte(s.Digest))
	h.Write([]byte(s.PrevHash))
	for _, gap := range s.Missing {
		binary.BigEndian.PutUint64(n[:], gap.From)
		h.Write(n[:])
		binary.BigEndian.PutUint64(n[:], gap.To)
		h.Write(n[:])
	}
	return hex.EncodeToString(h.Sum(nil))
}

// VerifyChain replays the chain and checks every seal: the index follows from
// the previous one, each seal links to the previous hash, the digest matches
// the entries it carries, the hash matches the header, and the signature is the
// signer's over that hash. It stops at the first seal that fails and reports
// its index, so an operator can point at the batch that broke.
func VerifyChain(seals []Seal) error {
	if len(seals) == 0 {
		return errors.New("record: no seals to verify")
	}
	return VerifyContinuation(seals, 1, ZeroHash, 0)
}

// VerifyContinuation verifies a segment of a chain after the supplied
// checkpoint. The first index, previous hash and previous raw-stream sequence
// come from a verified checkpoint. This lets a sink resume without replaying
// the entire chain on every sealing tick.
func VerifyContinuation(seals []Seal, firstIndex uint64, prevHash string, prevLastSeq uint64) error {
	if len(seals) == 0 {
		return nil
	}
	if prevHash == "" {
		prevHash = ZeroHash
	}
	for i, s := range seals {
		want := firstIndex + uint64(i)
		if s.Index != want {
			return fmt.Errorf("record: seal at segment position %d carries index %d, want %d", i, s.Index, want)
		}
		if s.Version != Version {
			return fmt.Errorf("record: seal %d has version %d, this build reads %d", s.Index, s.Version, Version)
		}
		if s.PrevHash != prevHash {
			return fmt.Errorf("record: seal %d does not chain: prev_hash %s, previous %s", s.Index, s.PrevHash, prevHash)
		}
		if want == 1 && s.FirstSeq != 1 {
			return fmt.Errorf("record: chain starts at sequence %d, want 1", s.FirstSeq)
		}
		if want > 1 && (prevLastSeq == ^uint64(0) || s.FirstSeq != prevLastSeq+1) {
			return fmt.Errorf("record: seal %d covers sequence %d after previous range ended at %d", s.Index, s.FirstSeq, prevLastSeq)
		}
		if s.Count != len(s.Entries) {
			return fmt.Errorf("record: seal %d says %d entries, carries %d", s.Index, s.Count, len(s.Entries))
		}
		if len(s.Entries) > 0 {
			if !s.FirstTime.Equal(s.Entries[0].Time.UTC()) || !s.LastTime.Equal(s.Entries[len(s.Entries)-1].Time.UTC()) {
				return fmt.Errorf("record: seal %d time bounds do not match its entries", s.Index)
			}
		} else if !s.FirstTime.IsZero() || !s.LastTime.IsZero() {
			return fmt.Errorf("record: gap-only seal %d has event time bounds", s.Index)
		}
		if s.FirstSeq == 0 || s.LastSeq < s.FirstSeq {
			return fmt.Errorf("record: seal %d has an invalid covered sequence range", s.Index)
		}
		if err := validateCoverage(s.FirstSeq, s.LastSeq, s.Entries, s.Missing); err != nil {
			return fmt.Errorf("record: seal %d: %w", s.Index, err)
		}
		if got := Digest(s.Entries); got != s.Digest {
			return fmt.Errorf("record: seal %d digest does not match its entries (entries changed)", s.Index)
		}
		if got := sealHash(s); got != s.Hash {
			return fmt.Errorf("record: seal %d hash does not match its header (header changed)", s.Index)
		}
		pub, err := hex.DecodeString(s.Signer)
		if err != nil || len(pub) != ed25519.PublicKeySize {
			return fmt.Errorf("record: seal %d has an unreadable signer", s.Index)
		}
		sig, err := hex.DecodeString(s.Signature)
		if err != nil || len(sig) != ed25519.SignatureSize {
			return fmt.Errorf("record: seal %d has an unreadable signature", s.Index)
		}
		if !ed25519.Verify(ed25519.PublicKey(pub), mustHex(s.Hash), sig) {
			return fmt.Errorf("record: seal %d signature does not verify (seal or signer changed)", s.Index)
		}
		prevHash = s.Hash
		prevLastSeq = s.LastSeq
	}
	return nil
}

// validateCoverage requires every sequence between the seal bounds to appear
// exactly once as either an entry or an explicit missing range. That detects a
// gap the writer forgot to record, as well as overlapping or out-of-order data.
func validateCoverage(first, last uint64, entries []Entry, missing []SequenceRange) error {
	for i := 1; i < len(entries); i++ {
		if entries[i].Seq <= entries[i-1].Seq {
			return fmt.Errorf("entries are not in stream order at sequences %d then %d", entries[i-1].Seq, entries[i].Seq)
		}
	}
	type span struct{ from, to uint64 }
	spans := make([]span, 0, len(entries)+len(missing))
	for _, e := range entries {
		spans = append(spans, span{e.Seq, e.Seq})
	}
	for _, g := range missing {
		if g.From == 0 || g.To < g.From {
			return fmt.Errorf("invalid missing range %d..%d", g.From, g.To)
		}
		spans = append(spans, span{g.From, g.To})
	}
	sort.Slice(spans, func(i, j int) bool { return spans[i].from < spans[j].from })
	next := first
	for _, v := range spans {
		if v.from != next {
			return fmt.Errorf("coverage gap or overlap at sequence %d (next span starts at %d)", next, v.from)
		}
		if v.to == ^uint64(0) {
			next = v.to
		} else {
			next = v.to + 1
		}
	}
	if len(spans) == 0 {
		return fmt.Errorf("coverage is empty for sequence range %d..%d", first, last)
	}
	if spans[len(spans)-1].to != last {
		return fmt.Errorf("coverage ends at %d, seal ends at %d", spans[len(spans)-1].to, last)
	}
	return nil
}

// VerifyChainSigned is VerifyChain with the issuer pinned: every seal must carry
// the expected signer. Without the pin, a chain verifies against whatever key
// each seal names, so a writer with access to the seal stream could append
// seals signed by a key of its own and the replay would still pass.
func VerifyChainSigned(seals []Seal, expectedSigner string) error {
	if expectedSigner == "" {
		return VerifyChain(seals)
	}
	if err := VerifyChain(seals); err != nil {
		return err
	}
	return VerifyChainTrusted(seals, []string{expectedSigner})
}

// VerifyChainTrusted checks the seal chain and requires each signer to appear
// in the configured trust set. A trust set may contain more than one key
// during rotation. Retain old public keys while seals signed by them remain in
// the chain.
func VerifyChainTrusted(seals []Seal, trusted []string) error {
	v := NewChainVerifier(trusted)
	for _, s := range seals {
		if err := v.Add(s); err != nil {
			return err
		}
	}
	_, err := v.Finish()
	return err
}

// VerificationSummary is what a successful chain replay can report without
// retaining every seal in memory.
type VerificationSummary struct {
	Seals            int
	Entries          int
	MissingRanges    int
	MissingSequences uint64
	FirstSeq         uint64
	LastSeq          uint64
	Signers          []string
}

// ChainVerifier replays seals in order with bounded memory. Use it when a
// stream can hold more seals than fit in one API response or process buffer.
type ChainVerifier struct {
	nextIndex uint64
	prevHash  string
	prevSeq   uint64
	trusted   map[string]struct{}
	signers   map[string]struct{}
	summary   VerificationSummary
	failed    error
}

// NewChainVerifier starts a chain replay. The trust set must contain the public
// keys of every issuer that signed a retained seal, including old keys that the
// deployment rotated away from.
func NewChainVerifier(trusted []string) *ChainVerifier {
	set := make(map[string]struct{}, len(trusted))
	for _, signer := range trusted {
		set[signer] = struct{}{}
	}
	return &ChainVerifier{nextIndex: 1, prevHash: ZeroHash, trusted: set, signers: map[string]struct{}{}}
}

// Add checks one seal, then advances the chain state. It returns the first
// error and keeps it, so later Add calls cannot skip a broken seal.
func (v *ChainVerifier) Add(seal Seal) error {
	if v.failed != nil {
		return v.failed
	}
	if len(v.trusted) == 0 {
		v.failed = errors.New("record: no trusted signers configured")
		return v.failed
	}
	if err := VerifyContinuation([]Seal{seal}, v.nextIndex, v.prevHash, v.prevSeq); err != nil {
		v.failed = fmt.Errorf("%w: %v", ErrInvalidChain, err)
		return v.failed
	}
	if _, ok := v.trusted[seal.Signer]; !ok {
		v.failed = fmt.Errorf("%w: seal %d was signed by untrusted issuer %s", ErrInvalidChain, seal.Index, seal.Signer)
		return v.failed
	}
	if v.summary.Seals == 0 {
		v.summary.FirstSeq = seal.FirstSeq
	}
	v.summary.Seals++
	v.summary.Entries += seal.Count
	v.summary.MissingRanges += len(seal.Missing)
	for _, gap := range seal.Missing {
		v.summary.MissingSequences += gap.To - gap.From + 1
	}
	v.summary.LastSeq = seal.LastSeq
	v.signers[seal.Signer] = struct{}{}
	v.nextIndex = seal.Index + 1
	v.prevHash = seal.Hash
	v.prevSeq = seal.LastSeq
	return nil
}

// Finish reports the chain summary after every seal verifies.
func (v *ChainVerifier) Finish() (VerificationSummary, error) {
	if v.failed != nil {
		return VerificationSummary{}, v.failed
	}
	if v.summary.Seals == 0 {
		return VerificationSummary{}, errors.New("record: no seals to verify")
	}
	for signer := range v.signers {
		v.summary.Signers = append(v.summary.Signers, signer)
	}
	sort.Strings(v.summary.Signers)
	return v.summary, nil
}

// Signers returns the distinct signer keys of a chain, so a verifier can state
// which issuers it checked.
func Signers(seals []Seal) []string {
	seen := map[string]struct{}{}
	var out []string
	for _, s := range seals {
		if _, ok := seen[s.Signer]; ok {
			continue
		}
		seen[s.Signer] = struct{}{}
		out = append(out, s.Signer)
	}
	sort.Strings(out)
	return out
}

// Marshal encodes a seal for the seal stream. The form is JSON so a reader
// outside fluxrig can verify the chain with a standard library.
func (s Seal) Marshal() ([]byte, error) {
	if s.Version == 0 {
		return nil, errors.New("record: seal without a version")
	}
	return json.Marshal(s)
}

// UnmarshalSeal decodes one seal from the seal stream.
func UnmarshalSeal(data []byte) (Seal, error) {
	var s Seal
	if err := json.Unmarshal(data, &s); err != nil {
		return Seal{}, fmt.Errorf("%w: decode seal: %v", ErrInvalidChain, err)
	}
	if s.Version != Version {
		return Seal{}, fmt.Errorf("%w: seal version %d, this build reads %d", ErrInvalidChain, s.Version, Version)
	}
	return s, nil
}

func mustHex(v string) []byte {
	b, err := hex.DecodeString(v)
	if err != nil {
		return nil
	}
	return b
}
