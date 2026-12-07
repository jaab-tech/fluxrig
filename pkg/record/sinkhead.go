// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package record

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
)

// ErrSinkAhead reports a sink that holds seals the local trail does not have:
// the local tail was cut, or the trail was restored from an older copy.
var ErrSinkAhead = errors.New("record: the sink holds seals the trail does not have")

// ErrSinkDiverged reports a seal at the same index with another hash: the sink
// and the trail disagree about history they both claim to hold.
var ErrSinkDiverged = errors.New("record: the sink and the trail disagree on a seal")

// SinkReader reads the newest seal an object store copy holds. Keys lists the
// object keys under a prefix and Fetch writes one object to a file. It is the
// read side of RemoteSink, so verification can compare the local trail with the
// copy it was supposed to match.
type SinkReader struct {
	Keys   func(ctx context.Context, prefix string) ([]string, error)
	Fetch  func(ctx context.Context, key, path string) error
	Prefix string
}

// Head returns the newest seal in the sink, and false when the sink is empty.
// SealObjectKey orders keys by the first entry's time and then by sequence, so
// the last key sorts to the newest seal.
func (r SinkReader) Head(ctx context.Context) (Seal, bool, error) {
	if r.Keys == nil || r.Fetch == nil {
		return Seal{}, false, fmt.Errorf("record: the sink reader is not wired")
	}
	prefix := r.Prefix
	if prefix == "" {
		prefix = "records"
	}
	keys, err := r.Keys(ctx, prefix+"/")
	if err != nil {
		return Seal{}, false, fmt.Errorf("record: list the sink: %w", err)
	}
	if len(keys) == 0 {
		return Seal{}, false, nil
	}
	sort.Strings(keys)
	newest := keys[len(keys)-1]
	tmp, err := os.CreateTemp("", "fluxrig-record-head-*.json")
	if err != nil {
		return Seal{}, false, fmt.Errorf("record: stage the sink head: %w", err)
	}
	path := tmp.Name()
	_ = tmp.Close()
	defer func() { _ = os.Remove(path) }()
	if err = r.Fetch(ctx, newest, path); err != nil {
		return Seal{}, false, fmt.Errorf("record: fetch the sink head %s: %w", newest, err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return Seal{}, false, fmt.Errorf("record: read the sink head: %w", err)
	}
	seal, err := UnmarshalSeal(data)
	if err != nil {
		return Seal{}, false, fmt.Errorf("record: decode the sink head %s: %w", newest, err)
	}
	return seal, true, nil
}

// CheckSinkHead compares the local chain with the newest seal the sink holds.
// local maps each seal index to its hash, and localLast is the newest index the
// trail holds. The head must verify on its own, by its own issuer. A head the
// trail has but with a different hash is a divergence. A head past the trail's
// end is a cut tail. A trail ahead of the sink passes: a seal is copied right
// after it is written, so the sink may lag by one seal.
func CheckSinkHead(local map[uint64]string, localLast uint64, head Seal, trusted []string) error {
	if err := VerifyContinuation([]Seal{head}, head.Index, head.PrevHash, head.FirstSeq-1); err != nil {
		return fmt.Errorf("record: the sink head does not verify: %w", err)
	}
	if !Trusts(trusted, head.Signer) {
		return fmt.Errorf("record: the sink head was signed by untrusted issuer %s", head.Signer)
	}
	if head.Index > localLast {
		return fmt.Errorf("%w: it holds seal %d and the trail ends at seal %d", ErrSinkAhead, head.Index, localLast)
	}
	if hash, ok := local[head.Index]; !ok || hash != head.Hash {
		return fmt.Errorf("%w at seal %d", ErrSinkDiverged, head.Index)
	}
	return nil
}
