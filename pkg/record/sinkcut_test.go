// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package record_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/johannesboyne/gofakes3"
	"github.com/johannesboyne/gofakes3/backend/s3mem"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/ingest/transport"
	"github.com/jaab-tech/fluxrig/pkg/record"
)

func s3Remote(t *testing.T) transport.Remote {
	t.Helper()
	srv := httptest.NewServer(gofakes3.New(s3mem.New()).Server())
	t.Cleanup(srv.Close)
	remote, err := transport.NewS3Remote(context.Background(), transport.S3Options{
		Endpoint: strings.TrimPrefix(srv.URL, "http://"), Bucket: "audit", Region: "us-east-1",
		AccessKey: "key", SecretKey: "secret", Plaintext: true,
	})
	require.NoError(t, err)
	return remote
}

func readerFor(remote transport.Remote, prefix string) record.SinkReader {
	return record.SinkReader{
		Prefix: prefix,
		Keys: func(ctx context.Context, p string) ([]string, error) {
			objs, err := remote.List(ctx, p)
			if err != nil {
				return nil, err
			}
			keys := make([]string, 0, len(objs))
			for _, o := range objs {
				keys = append(keys, o.Key)
			}
			return keys, nil
		},
		Fetch: remote.Get,
	}
}

func heldSeal(t *testing.T, remote transport.Remote, key string) record.Seal {
	t.Helper()
	path := filepath.Join(t.TempDir(), "held.json")
	require.NoError(t, remote.Get(context.Background(), key, path))
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	seal, err := record.UnmarshalSeal(data)
	require.NoError(t, err)
	return seal
}

func TestRemoteSinkNeverReplacesAnotherSeal(t *testing.T) {
	ctx := context.Background()
	remote := s3Remote(t)
	sink := record.RemoteSink{Remote: remote, Prefix: "records"}
	at := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	build := func(action string) (record.Seal, []byte) {
		e := record.Entry{Subject: "flux.record.mixer", Seq: 1, Time: at, Data: []byte(`{"action":"` + action + `"}`)}
		seal, err := record.BuildSeal(1, record.ZeroHash, []record.Entry{e}, nil, 1, 1, key(t))
		require.NoError(t, err)
		data, err := seal.Marshal()
		require.NoError(t, err)
		return seal, data
	}
	old, oldData := build("old-chain")
	require.NoError(t, sink.PutSeal(ctx, old, oldData))
	require.NoError(t, sink.PutSeal(ctx, old, oldData), "the same seal again must be a no-op")

	// A new chain after a lost trail: seal 1 again, same first sequence and
	// day, so the same key.
	fresh, freshData := build("new-chain")
	require.Equal(t, record.SealObjectKey("records", old), record.SealObjectKey("records", fresh))
	err := sink.PutSeal(ctx, fresh, freshData)
	require.ErrorIs(t, err, record.ErrSinkConflict)
	require.Equal(t, old.Hash, heldSeal(t, remote, record.SealObjectKey("records", old)).Hash, "the old seal was replaced")
}

func TestSealerDoesNotStartASecondChainOverALostTrail(t *testing.T) {
	remote := s3Remote(t)
	priv := key(t)
	signerID, err := record.SigningKeyID(priv)
	require.NoError(t, err)
	sealerOn := func(st *record.Store, prefix string) *record.Sealer {
		reader := readerFor(remote, prefix)
		return &record.Sealer{
			Store: st, Signer: priv, Held: func() bool { return true },
			Sink: record.RemoteSink{Remote: remote, Prefix: prefix}, SinkHead: reader.Head,
			Checkpoint: &memoryCheckpoint{}, SinkID: prefix,
			TrustedSigners: []string{signerID}, Metrics: &record.Metrics{},
		}
	}

	// The first chain, one seal, copied to the sink.
	ctx, first, js := streamAndSeal(t)
	publish(t, ctx, js, "flux.record.mixer", `{"type":"management","action":"first-chain"}`)
	require.NoError(t, sealerOn(first, "records").SealOnce(ctx))
	seals, err := first.Seals(ctx, 0)
	require.NoError(t, err)
	require.Len(t, seals, 1)
	oldKey := record.SealObjectKey("records", seals[0])

	// The Mixer loses its JetStream store and its checkpoint: an empty trail,
	// the same sink.
	ctx, lost, js := streamAndSeal(t)
	publish(t, ctx, js, "flux.record.mixer", `{"type":"management","action":"after-the-loss"}`)
	sealer := sealerOn(lost, "records")
	err = sealer.SealOnce(ctx)
	require.ErrorIs(t, err, record.ErrSinkAhead)
	again, err := lost.Seals(ctx, 0)
	require.NoError(t, err)
	require.Empty(t, again, "the sealer started a new chain over the old one")
	require.Equal(t, seals[0].Hash, heldSeal(t, remote, oldKey).Hash, "the old seal was replaced")

	// The recovery: a new prefix starts a new chain beside the old one.
	require.NoError(t, sealerOn(lost, "records-2").SealOnce(ctx))
	again, err = lost.Seals(ctx, 0)
	require.NoError(t, err)
	require.Len(t, again, 1)
	require.Equal(t, seals[0].Hash, heldSeal(t, remote, oldKey).Hash)
	require.Equal(t, again[0].Hash, heldSeal(t, remote, record.SealObjectKey("records-2", again[0])).Hash)
}

func TestSealerWaitsForAnUnreachableSinkBeforeItsFirstSeal(t *testing.T) {
	ctx, st, js := streamAndSeal(t)
	publish(t, ctx, js, "flux.record.mixer", `{"type":"management","action":"a"}`)
	down := true
	sealer := &record.Sealer{
		Store: st, Signer: key(t), Held: func() bool { return true },
		Sink: &captureSink{}, Checkpoint: &memoryCheckpoint{}, SinkID: "remote",
		SinkHead: func(context.Context) (record.Seal, bool, error) {
			if down {
				return record.Seal{}, false, errors.New("connection refused")
			}
			return record.Seal{}, false, nil
		},
	}
	require.Error(t, sealer.SealOnce(ctx))
	seals, err := st.Seals(ctx, 0)
	require.NoError(t, err)
	require.Empty(t, seals, "sealed without knowing what the sink holds")

	down = false
	require.NoError(t, sealer.SealOnce(ctx))
	seals, err = st.Seals(ctx, 0)
	require.NoError(t, err)
	require.Len(t, seals, 1)
}
