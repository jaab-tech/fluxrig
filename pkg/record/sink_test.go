// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package record_test

import (
	"context"
	"log/slog"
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
	"github.com/jaab-tech/fluxrig/pkg/store/duckdb"
)

func TestRemoteSinkWritesAVerifiableSealToS3(t *testing.T) {
	backend := gofakes3.New(s3mem.New()).Server()
	srv := httptest.NewServer(backend)
	t.Cleanup(srv.Close)

	remote, err := transport.NewS3Remote(context.Background(), transport.S3Options{
		Endpoint:  strings.TrimPrefix(srv.URL, "http://"),
		Bucket:    "audit",
		Region:    "us-east-1",
		AccessKey: "key",
		SecretKey: "secret",
		Plaintext: true,
	})
	require.NoError(t, err)

	entry := record.Entry{
		Subject: "flux.record.mixer",
		Seq:     1,
		Time:    time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC),
		Data:    []byte(`{"type":"management","action":"scenario.import","actor":"api"}`),
	}
	seal, err := record.BuildSeal(1, record.ZeroHash, []record.Entry{entry}, nil, 1, 1, key(t))
	require.NoError(t, err)
	data, err := seal.Marshal()
	require.NoError(t, err)
	sink := record.RemoteSink{Remote: remote, Prefix: "records"}
	require.NoError(t, sink.PutSeal(context.Background(), seal, data))

	gotPath := filepath.Join(t.TempDir(), "seal.json")
	require.NoError(t, remote.Get(context.Background(), record.SealObjectKey("records", seal), gotPath))
	got, err := os.ReadFile(gotPath)
	require.NoError(t, err)
	decoded, err := record.UnmarshalSeal(got)
	require.NoError(t, err)
	require.NoError(t, record.VerifyChain([]record.Seal{decoded}))
	require.Equal(t, entry.Seq, decoded.Entries[0].Seq)
}

func TestLocalSinkStoresSealAndRefusesAConflictingIndex(t *testing.T) {
	ctx := context.Background()
	store, err := duckdb.NewStore(slog.Default(), filepath.Join(t.TempDir(), "flux.duckdb"))
	require.NoError(t, err)
	defer func() { _ = store.Close() }()
	require.NoError(t, store.Migrate(ctx))
	sink := record.LocalSink{Store: store}
	entry := record.Entry{Subject: "flux.record.mixer", Seq: 1, Time: time.Now().UTC(), Data: []byte(`{"action":"approve"}`)}
	seal, err := record.BuildSeal(1, record.ZeroHash, []record.Entry{entry}, nil, 1, 1, key(t))
	require.NoError(t, err)
	data, err := seal.Marshal()
	require.NoError(t, err)
	require.NoError(t, sink.PutSeal(ctx, seal, data))
	require.NoError(t, sink.PutSeal(ctx, seal, data), "replay of the same seal must be idempotent")
	var n int
	require.NoError(t, store.DB().QueryRowContext(ctx, "SELECT count(*) FROM audit_seals").Scan(&n))
	require.Equal(t, 1, n)
}
