// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package record

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/jaab-tech/fluxrig/pkg/ingest/transport"
)

// Remote is the object-store surface a sink needs. It is pkg/transport.Remote
// narrowed to what a copy of the trail uses, so the configured telemetry
// bucket can back the audit sink too. List and Get let the sink look at a key
// before it writes it.
type Remote interface {
	Put(ctx context.Context, key, path string) (string, error)
	List(ctx context.Context, prefix string) ([]transport.RemoteObject, error)
	Get(ctx context.Context, key, path string) error
}

// ErrSinkConflict reports a key of the sink that already holds another seal.
// The sink never replaces it: the object it holds may be the only copy left
// of an older chain.
var ErrSinkConflict = errors.New("record: the sink holds another seal under this key")

// SinkCheckpoint persists the last seal an external sink confirmed. A
// per-Mixer checkpoint survives process restarts. A new lease holder can have
// an older checkpoint, so it copies seals the sink already holds: S3/NATS sinks
// find the same seal under its key and leave it, and OTLP can receive a
// duplicate. The canonical chain remains in the seal stream.
type SinkCheckpoint interface {
	LoadRecordSinkCheckpoint(ctx context.Context, sinkID string) (index, lastSeq uint64, hash string, found bool, err error)
	SaveRecordSinkCheckpoint(ctx context.Context, sinkID string, index, lastSeq uint64, hash string) error
}

// RemoteSink writes each seal to an object store, one JSON object per seal.
type RemoteSink struct {
	Remote Remote
	Prefix string
}

// LocalSealStore is the local DuckDB surface the audit sink needs. It lives in
// pkg/record as an interface so this package does not own the Mixer database.
type LocalSealStore interface {
	PutRecordSeal(ctx context.Context, index, firstSeq, lastSeq uint64, hash string, sealedAt time.Time, data []byte) error
}

// LocalSink keeps a local copy of each seal in the Mixer's DuckDB. It is useful
// for a single-Mixer deployment. For a cluster, use S3, NATS or OTLP so the
// copy is outside the holder that wrote it.
type LocalSink struct{ Store LocalSealStore }

// PutSeal implements Sink.
func (s LocalSink) PutSeal(ctx context.Context, seal Seal, data []byte) error {
	if s.Store == nil {
		return fmt.Errorf("record: local sink has no store")
	}
	return s.Store.PutRecordSeal(ctx, seal.Index, seal.FirstSeq, seal.LastSeq, seal.Hash, seal.SealedAt, data)
}

// PutSeal implements Sink. It writes each key once. The same seal again is a
// no-op, and another seal under the key is ErrSinkConflict: a Mixer that lost
// its trail starts a new chain at seal 1, and its first seal has the key of the
// old chain's first seal. The check and the write are two requests, so the
// sealer's lease, not the store, keeps a second writer away.
func (s RemoteSink) PutSeal(ctx context.Context, seal Seal, data []byte) error {
	if s.Remote == nil {
		return fmt.Errorf("record: sink has no remote store")
	}
	key := SealObjectKey(s.Prefix, seal)
	held, found, err := s.held(ctx, key)
	if err != nil {
		return err
	}
	if found {
		if held.Index == seal.Index && held.Hash == seal.Hash {
			return nil
		}
		return fmt.Errorf("%w: %s holds seal %d (%s), not seal %d (%s)", ErrSinkConflict, key, held.Index, held.Hash, seal.Index, seal.Hash)
	}
	path, err := stage("fluxrig-record-seal-*.json", data)
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(path) }()
	if _, err := s.Remote.Put(ctx, key, path); err != nil {
		return fmt.Errorf("record: put seal %d: %w", seal.Index, err)
	}
	return nil
}

// held reads the seal the sink holds under key. An object that does not
// decode as a seal is a conflict too: the sink does not overwrite what it
// cannot read.
func (s RemoteSink) held(ctx context.Context, key string) (Seal, bool, error) {
	objs, err := s.Remote.List(ctx, key)
	if err != nil {
		return Seal{}, false, fmt.Errorf("record: look up %s in the sink: %w", key, err)
	}
	exists := false
	for _, o := range objs {
		if o.Key == key {
			exists = true
			break
		}
	}
	if !exists {
		return Seal{}, false, nil
	}
	path, err := stage("fluxrig-record-held-*.json", nil)
	if err != nil {
		return Seal{}, false, err
	}
	defer func() { _ = os.Remove(path) }()
	if err = s.Remote.Get(ctx, key, path); err != nil {
		return Seal{}, false, fmt.Errorf("record: read %s from the sink: %w", key, err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return Seal{}, false, fmt.Errorf("record: read %s from the sink: %w", key, err)
	}
	seal, err := UnmarshalSeal(data)
	if err != nil {
		return Seal{}, false, fmt.Errorf("%w: %s does not decode as a seal: %v", ErrSinkConflict, key, err)
	}
	return seal, true, nil
}

// stage writes data to a temporary file and returns its path.
func stage(pattern string, data []byte) (string, error) {
	tmp, err := os.CreateTemp("", pattern)
	if err != nil {
		return "", fmt.Errorf("record: stage the seal: %w", err)
	}
	path := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(path)
		return "", fmt.Errorf("record: stage the seal: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(path)
		return "", fmt.Errorf("record: stage the seal: %w", err)
	}
	return path, nil
}

// SealObjectKey is the object key of one seal:
// prefix/YYYY/MM/DD/records_<first_seq>.jsonl. The date comes from the first
// entry, so a key sorts by when the records happened, not by when the seal ran.
func SealObjectKey(prefix string, seal Seal) string {
	if prefix == "" {
		prefix = "records"
	}
	t := seal.FirstTime.UTC()
	if t.IsZero() {
		t = seal.SealedAt.UTC()
	}
	return fmt.Sprintf("%s/%04d/%02d/%02d/records_%020d.jsonl", prefix, t.Year(), int(t.Month()), t.Day(), seal.FirstSeq)
}
