// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package record

import (
	"context"
	"fmt"
	"os"
	"time"
)

// Remote is the object-store surface a sink needs. It is the same shape as
// pkg/ingest.Remote, narrowed to the one method a copy of the trail uses, so
// the configured telemetry bucket can back the audit sink too.
type Remote interface {
	Put(ctx context.Context, key, path string) (string, error)
}

// SinkCheckpoint persists the last seal an external sink confirmed. A
// per-Mixer checkpoint survives process restarts. A new lease holder can have
// an older checkpoint, so S3/NATS sinks replace the same object key and OTLP
// can receive a duplicate. The canonical chain remains in the seal stream.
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

// PutSeal implements Sink.
func (s RemoteSink) PutSeal(ctx context.Context, seal Seal, data []byte) error {
	if s.Remote == nil {
		return fmt.Errorf("record: sink has no remote store")
	}
	tmp, err := os.CreateTemp("", "fluxrig-record-seal-*.json")
	if err != nil {
		return fmt.Errorf("record: stage the seal: %w", err)
	}
	path := tmp.Name()
	defer func() { _ = os.Remove(path) }()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("record: stage the seal: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("record: stage the seal: %w", err)
	}
	if _, err := s.Remote.Put(ctx, SealObjectKey(s.Prefix, seal), path); err != nil {
		return fmt.Errorf("record: put seal %d: %w", seal.Index, err)
	}
	return nil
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
