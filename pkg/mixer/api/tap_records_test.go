// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/config"
	"github.com/jaab-tech/fluxrig/pkg/record"
	"github.com/jaab-tech/fluxrig/pkg/snake"
	"github.com/jaab-tech/fluxrig/pkg/tap"
	"github.com/jaab-tech/fluxrig/pkg/tapstore"
)

type tapStoreFixture struct {
	srv     *Server
	handler http.Handler
	files   *tapstore.Files
	events  *capturePub
}

// newTapStoreFixture is a Mixer API with a store that holds, for rack-1, a
// masked request, a clear request and a reply, seen a minute ago and kept a
// day.
func newTapStoreFixture(t *testing.T) *tapStoreFixture {
	t.Helper()
	files, err := tapstore.Open(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { _ = files.Close() })
	at := time.Now().Add(-time.Minute).UTC()
	var rows []tapstore.Row
	for i, rec := range []tap.Record{
		{Time: at, MsgID: "m1", Direction: tap.Out, MTI: "0200"},
		{Time: at.Add(time.Second), MsgID: "m2", Direction: tap.Out, MTI: "0200", Clear: true},
		{Time: at.Add(2 * time.Second), MsgID: "m3", RequestID: "m1", Direction: tap.In, MTI: "0210"},
	} {
		rec.KeepMillis = (24 * time.Hour).Milliseconds()
		data, errMarshal := json.Marshal(rec)
		require.NoError(t, errMarshal)
		row, ok, errRow := tapstore.RowOf("rack-1", "codec", "in", data)
		require.NoError(t, errRow, i)
		require.True(t, ok)
		rows = append(rows, row)
	}
	require.NoError(t, files.Write(context.Background(), 1, rows))

	cfg := &config.MixerConfig{}
	cfg.API.AuthToken = tapTestToken
	cfg.Tap.Store = config.TapStoreConfig{Enabled: true, MaxKeep: "24h", MaxRows: 1000, MaxPage: 2}
	srv := NewServer(&MockRegistry{}, nil, nil, nil, nil, uuid.Nil, uuid.Nil, cfg, nil, nil)
	events := &capturePub{}
	srv.records = &record.Emitter{Pub: events, Subject: "flux.record.mixer"}
	srv.SetTapStore(&tapstore.Store{Files: files})
	return &tapStoreFixture{srv: srv, handler: srv.Handler(), files: files, events: events}
}

func (f *tapStoreFixture) do(t *testing.T, method, path string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, nil)
	req.Header.Set("Authorization", "Bearer "+tapTestToken)
	rec := httptest.NewRecorder()
	f.handler.ServeHTTP(rec, req)
	return rec
}

func decodeRecords(t *testing.T, rec *httptest.ResponseRecorder) (int64, []string) {
	t.Helper()
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var resp TapRecordsResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	var ids []string
	for _, raw := range resp.Records {
		var r tap.Record
		require.NoError(t, json.Unmarshal(raw, &r))
		ids = append(ids, r.MsgID)
	}
	return resp.Total, ids
}

// The records come back newest first, paged, filtered, and as the Rack
// published them. A read that returns a clear record is audited.
func TestTapRecordsAPIReadsTheStore(t *testing.T) {
	f := newTapStoreFixture(t)

	total, ids := decodeRecords(t, f.do(t, http.MethodGet, "/api/v1/taps/records?rack=rack-1"))
	require.Equal(t, int64(3), total)
	require.Equal(t, []string{"m3", "m2"}, ids, "the newest first, max_page records")
	require.Len(t, f.events.events, 1, "m2 is clear")
	require.Equal(t, "tap.records.read", f.events.events[0].Action)
	require.Equal(t, "1", f.events.events[0].Attrs["clear_records"])

	_, ids = decodeRecords(t, f.do(t, http.MethodGet, "/api/v1/taps/records?order=oldest&limit=1&offset=2"))
	require.Equal(t, []string{"m3"}, ids)
	_, ids = decodeRecords(t, f.do(t, http.MethodGet, "/api/v1/taps/records?request_id=m1"))
	require.Equal(t, []string{"m3"}, ids)
	_, ids = decodeRecords(t, f.do(t, http.MethodGet, "/api/v1/taps/records?message=0200&direction=out&order=oldest"))
	require.Equal(t, []string{"m1", "m2"}, ids)
	require.Len(t, f.events.events, 2)

	for _, bad := range []string{"limit=3", "limit=-1", "direction=up", "order=random", "from=yesterday"} {
		rec := f.do(t, http.MethodGet, "/api/v1/taps/records?"+bad)
		require.Equal(t, http.StatusBadRequest, rec.Code, bad)
	}
}

// A read session gets no clear record.
func TestTapRecordsAPIGivesAReaderMaskedRecordsOnly(t *testing.T) {
	f := newTapStoreFixture(t)
	req := httptest.NewRequest(http.MethodGet, "/api/v1/taps/records?order=oldest", nil)
	req = req.WithContext(context.WithValue(req.Context(), sessionCtxKey{}, session{Scope: ScopeRead}))
	rec := httptest.NewRecorder()
	f.srv.handleTapRecords(rec, req)
	total, ids := decodeRecords(t, rec)
	require.Equal(t, int64(2), total)
	require.Equal(t, []string{"m1", "m3"}, ids)
	require.Empty(t, f.events.events)
}

func TestTapStorageAPICountsTheStore(t *testing.T) {
	f := newTapStoreFixture(t)
	rec := f.do(t, http.MethodGet, "/api/v1/taps/storage")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var resp TapStorageResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	require.Equal(t, "24h", resp.MaxKeep)
	require.Len(t, resp.Ports, 1)
	g := resp.Ports[0]
	require.Equal(t, "rack-1", g.Rack)
	require.Equal(t, "codec", g.Gear)
	require.Equal(t, "in", g.Port)
	require.Equal(t, int64(3), g.Rows)
	require.NotNil(t, g.Oldest)
	require.Positive(t, g.Bytes)
}

// A purge needs a filter or all=true, and is audited with what it removed.
func TestTapPurgeAPIRemovesAndRecords(t *testing.T) {
	f := newTapStoreFixture(t)
	require.Equal(t, http.StatusBadRequest, f.do(t, http.MethodDelete, "/api/v1/taps/records").Code)
	require.Equal(t, http.StatusBadRequest, f.do(t, http.MethodDelete, "/api/v1/taps/records?gear=codec").Code)
	require.Equal(t, http.StatusBadRequest, f.do(t, http.MethodDelete, "/api/v1/taps/records?rack=rack-1&port=in").Code)

	rec := f.do(t, http.MethodDelete, "/api/v1/taps/records?rack=rack-1&gear=codec&port=in")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var resp TapPurgeResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	require.Equal(t, int64(3), resp.Rows)
	require.Len(t, f.events.events, 1)
	ev := f.events.events[0]
	require.Equal(t, "tap.records.purge", ev.Action)
	require.Equal(t, "rack-1/codec/in", ev.Object)
	require.Equal(t, "in", ev.Attrs["port"])
	require.Equal(t, "3", ev.Attrs["rows"])

	total, _ := decodeRecords(t, f.do(t, http.MethodGet, "/api/v1/taps/records"))
	require.Zero(t, total)
	require.Equal(t, http.StatusOK, f.do(t, http.MethodDelete, "/api/v1/taps/records?all=true").Code)
}

func TestTapStoreRoutesAnswer501WhenTheStoreIsOff(t *testing.T) {
	cfg := &config.MixerConfig{}
	cfg.API.AuthToken = tapTestToken
	srv := NewServer(&MockRegistry{}, nil, nil, nil, nil, uuid.Nil, uuid.Nil, cfg, nil, nil)
	f := &tapStoreFixture{srv: srv, handler: srv.Handler()}
	for _, m := range []string{http.MethodGet, http.MethodDelete} {
		require.Equal(t, http.StatusNotImplemented, f.do(t, m, "/api/v1/taps/records?all=true").Code, m)
	}
	require.Equal(t, http.StatusNotImplemented, f.do(t, http.MethodGet, "/api/v1/taps/storage").Code)
}

// A Mixer without the lease sends a purge to the Mixer that writes the store,
// and answers 503, to retry, when no Mixer does.
func TestTapPurgeIsForwardedToTheWriter(t *testing.T) {
	ns, err := snake.NewServer(context.Background(), snake.Config{
		Port: -1, StoreDir: t.TempDir(), StreamName: "flux-tap-records", StreamSubjects: []string{tap.KeepSubjects},
	})
	require.NoError(t, err)
	t.Cleanup(ns.Shutdown)
	nc, err := nats.Connect(ns.ClientURL())
	require.NoError(t, err)
	t.Cleanup(nc.Close)

	f := newTapStoreFixture(t)
	other, err := tapstore.Open(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { _ = other.Close() })
	f.srv.SetTapStore(&tapstore.Store{Files: other, Held: func() bool { return false }, NC: nc, Timeout: 300 * time.Millisecond})

	rec := f.do(t, http.MethodDelete, "/api/v1/taps/records?rack=rack-1")
	require.Equal(t, http.StatusServiceUnavailable, rec.Code, rec.Body.String())
	require.NotEmpty(t, rec.Header().Get("Retry-After"))

	// The writer: a Mixer that holds the lease and takes the purges.
	stop := tapstore.ServePurges(nc, f.files, slog.New(slog.DiscardHandler))
	t.Cleanup(stop)
	rec = f.do(t, http.MethodDelete, "/api/v1/taps/records?rack=rack-1")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	list, err := f.files.List()
	require.NoError(t, err)
	require.Empty(t, list, "the writer's files are purged")
}

// The histogram counts what the records query would return, by interval.
func TestTapHistogramCountsTheStoredRecords(t *testing.T) {
	f := newTapStoreFixture(t)
	rec := f.do(t, http.MethodGet, "/api/v1/taps/records/histogram?rack=rack-1&gear=codec&port=in&interval=1h")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var resp TapHistogramResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	require.Equal(t, "1h0m0s", resp.Interval)
	require.Equal(t, int64(3), resp.Total)

	require.Equal(t, http.StatusBadRequest, f.do(t, http.MethodGet, "/api/v1/taps/records/histogram?interval=500ms").Code)
	require.Equal(t, http.StatusBadRequest, f.do(t, http.MethodGet, "/api/v1/taps/records/histogram?interval=1s&from=2020-01-01T00:00:00Z").Code,
		"years in seconds are too many intervals")
	require.Empty(t, f.events.events, "a count reads no record")
}
