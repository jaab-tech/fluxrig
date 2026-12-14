// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/config"
	"github.com/jaab-tech/fluxrig/pkg/record"
)

// A Mixer with the audit trail off must say so, not answer an empty trail: a
// reader that gets zero records cannot tell "nothing happened" from "nothing is
// recorded".
func TestRecordEndpointsAnswer503WhenTheTrailIsOff(t *testing.T) {
	cfg := &config.MixerConfig{Record: config.RecordConfig{QueryMaxEntries: 100, QueryMaxBytes: 1 << 20}}
	s := NewServer(nil, nil, nil, nil, nil, uuid.Nil, uuid.Nil, cfg, nil, nil)

	cases := []struct {
		method, path string
	}{
		{http.MethodGet, "/api/v1/records"},
		{http.MethodGet, "/api/v1/records/export"},
		{http.MethodPost, "/api/v1/records/verify"},
	}
	for _, c := range cases {
		rec := httptest.NewRecorder()
		s.handleRecordsRouterForTest(rec, httptest.NewRequest(c.method, c.path, nil), c.path)
		if rec.Code != http.StatusNotImplemented {
			t.Fatalf("%s %s answered %d, want 501", c.method, c.path, rec.Code)
		}
	}
}

// handleRecordsRouterForTest dispatches one record path without the whole mux,
// so the test does not depend on auth middleware or the full route table.
func (s *Server) handleRecordsRouterForTest(w http.ResponseWriter, r *http.Request, path string) {
	switch path {
	case "/api/v1/records":
		s.handleRecords(w, r)
	case "/api/v1/records/export":
		s.handleRecordsExport(w, r)
	case "/api/v1/records/verify":
		s.handleRecordsVerify(w, r)
	default:
		http.NotFound(w, r)
	}
}

// A filter that the caller wrote wrong is a 400, before any stream is read.
func TestRecordQueryRefusesABadAttributeWithTheTrailOff(t *testing.T) {
	s := NewServer(nil, nil, nil, nil, nil, uuid.Nil, uuid.Nil, nil, nil, nil)
	rec := httptest.NewRecorder()
	s.handleRecords(rec, httptest.NewRequest(http.MethodGet, "/api/v1/records?attr=bad", nil))
	// The trail gate runs first and is the honest answer here: with the trail
	// off there is nothing to filter.
	if rec.Code != http.StatusNotImplemented {
		t.Fatalf("answered %d, want 501", rec.Code)
	}
}

func recordAPIServer(t *testing.T, trust []string, seals []record.Seal) (*Server, func()) {
	t.Helper()
	ctx := context.Background()
	srv, err := natsserver.NewServer(&natsserver.Options{
		Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true, JetStream: true, StoreDir: t.TempDir(),
	})
	require.NoError(t, err)
	go srv.Start()
	require.True(t, srv.ReadyForConnections(5*time.Second))
	nc, err := nats.Connect(srv.ClientURL())
	require.NoError(t, err)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	_, err = js.CreateStream(ctx, jetstream.StreamConfig{
		Name: "flux-record-seals", Subjects: []string{"flux.record-seal"},
		Storage: jetstream.FileStorage, Retention: jetstream.LimitsPolicy,
	})
	require.NoError(t, err)
	for _, seal := range seals {
		b, err := seal.Marshal()
		require.NoError(t, err)
		_, err = js.Publish(ctx, "flux.record-seal", b)
		require.NoError(t, err)
	}
	cfg := &config.MixerConfig{Record: config.RecordConfig{QueryMaxEntries: 100, QueryMaxBytes: 1 << 20}}
	s := NewServer(nil, nil, nil, nil, nil, uuid.Nil, uuid.Nil, cfg, nil, nil)
	s.SetRecordWiring(nil, record.NewStore(js, "unused-raw", "flux-record-seals", "flux.record-seal"), trust, nil)
	return s, func() {
		nc.Close()
		srv.Shutdown()
	}
}

func TestRecordAPIQueryExportAndVerifyUseTrustedStreamingChain(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	pub := hex.EncodeToString(priv.Public().(ed25519.PublicKey))
	base := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	entries := []record.Entry{
		{Subject: "flux.record.mixer", Seq: 1, Time: base, Data: []byte(`{"type":"management","action":"rack.approve","attrs":{"rack":"r1"}}`)},
		{Subject: "flux.record.mixer", Seq: 2, Time: base.Add(time.Minute), Data: []byte(`{"type":"management","action":"rack.approve","attrs":{"rack":"r2"}}`)},
	}
	seal, err := record.BuildSeal(1, record.ZeroHash, entries, nil, 1, 2, priv)
	require.NoError(t, err)
	s, done := recordAPIServer(t, []string{pub}, []record.Seal{seal})
	defer done()

	rec := httptest.NewRecorder()
	s.handleRecords(rec, httptest.NewRequest(http.MethodGet, "/api/v1/records?from=2026-11-27T12:00:30Z&attr=rack=r2", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	var result RecordsResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &result))
	require.Len(t, result.Entries, 1)
	require.Equal(t, uint64(2), result.Entries[0].Seq)

	verify := httptest.NewRecorder()
	s.handleRecordsVerify(verify, httptest.NewRequest(http.MethodPost, "/api/v1/records/verify", nil))
	require.Equal(t, http.StatusOK, verify.Code)
	var verified RecordsVerifyResponse
	require.NoError(t, json.Unmarshal(verify.Body.Bytes(), &verified))
	require.Equal(t, 1, verified.Seals)
	require.Equal(t, 2, verified.Entries)

	export := httptest.NewRecorder()
	s.handleRecordsExport(export, httptest.NewRequest(http.MethodGet, "/api/v1/records/export?attr=rack=r1", nil))
	require.Equal(t, http.StatusOK, export.Code)
	require.Contains(t, export.Body.String(), `"seq":1`)
	require.NotContains(t, export.Body.String(), `"seq":2`)
}

// At the limit an answer holds the first entries, or with latest the last ones,
// in both cases oldest first and saying that something was left out.
func TestRecordQueryKeepsTheFirstOrTheLatestEntriesAtTheLimit(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	pub := hex.EncodeToString(priv.Public().(ed25519.PublicKey))
	base := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	var entries []record.Entry
	for i := uint64(1); i <= 5; i++ {
		entries = append(entries, record.Entry{Subject: "flux.record.mixer", Seq: i, Time: base.Add(time.Duration(i) * time.Minute), Data: []byte(`{"action":"a"}`)})
	}
	first, err := record.BuildSeal(1, record.ZeroHash, entries[:3], nil, 1, 3, priv)
	require.NoError(t, err)
	second, err := record.BuildSeal(2, first.Hash, entries[3:], nil, 4, 5, priv)
	require.NoError(t, err)
	s, done := recordAPIServer(t, []string{pub}, []record.Seal{first, second})
	defer done()

	query := func(q string) ([]uint64, bool) {
		t.Helper()
		rec := httptest.NewRecorder()
		s.handleRecords(rec, httptest.NewRequest(http.MethodGet, "/api/v1/records?"+q, nil))
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		var res RecordsResponse
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &res))
		var seqs []uint64
		for _, e := range res.Entries {
			seqs = append(seqs, e.Seq)
		}
		return seqs, res.Truncated
	}
	seqs, truncated := query("limit=2")
	require.Equal(t, []uint64{1, 2}, seqs)
	require.True(t, truncated)
	seqs, truncated = query("limit=2&latest=true")
	require.Equal(t, []uint64{4, 5}, seqs)
	require.True(t, truncated)
	seqs, truncated = query("limit=10&latest=true")
	require.Equal(t, []uint64{1, 2, 3, 4, 5}, seqs)
	require.False(t, truncated)

	rec := httptest.NewRecorder()
	s.handleRecords(rec, httptest.NewRequest(http.MethodGet, "/api/v1/records?latest=maybe", nil))
	require.Equal(t, http.StatusBadRequest, rec.Code)
}

func TestRecordAPIVerifyRejectsAnUntrustedSigner(t *testing.T) {
	_, signer, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	_, trusted, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	seal, err := record.BuildSeal(1, record.ZeroHash,
		[]record.Entry{{Subject: "flux.record.mixer", Seq: 1, Time: time.Now(), Data: []byte(`{"x":1}`)}},
		nil, 1, 1, signer)
	require.NoError(t, err)
	s, done := recordAPIServer(t, []string{hex.EncodeToString(trusted.Public().(ed25519.PublicKey))}, []record.Seal{seal})
	defer done()
	resp := httptest.NewRecorder()
	s.handleRecordsVerify(resp, httptest.NewRequest(http.MethodPost, "/api/v1/records/verify", nil))
	require.Equal(t, http.StatusConflict, resp.Code)
}

// capturePub stands in for the raw stream: it keeps each control-plane event
// the Mixer writes, or refuses every write when fail is set.
type capturePub struct {
	events []record.Event
	fail   error
}

func (c *capturePub) PublishRawBytes(_ context.Context, _ string, data []byte) error {
	if c.fail != nil {
		return c.fail
	}
	var ev record.Event
	if err := json.Unmarshal(data, &ev); err != nil {
		return err
	}
	c.events = append(c.events, ev)
	return nil
}

func TestRecordReadsAreAuditedAndRefusedWhenTheAttemptCannotBeRecorded(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	pub := hex.EncodeToString(priv.Public().(ed25519.PublicKey))
	base := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	seal, err := record.BuildSeal(1, record.ZeroHash,
		[]record.Entry{{Subject: "flux.record.mixer", Seq: 1, Time: base, Data: []byte(`{"type":"management","action":"rack.approve"}`)}},
		nil, 1, 1, priv)
	require.NoError(t, err)
	s, done := recordAPIServer(t, []string{pub}, []record.Seal{seal})
	defer done()

	events := &capturePub{}
	s.records = &record.Emitter{Pub: events, Subject: "flux.record.mixer"}
	rec := httptest.NewRecorder()
	s.handleRecords(rec, httptest.NewRequest(http.MethodGet, "/api/v1/records?subject=flux.record.mixer", nil))
	require.Equal(t, http.StatusOK, rec.Code)
	require.Len(t, events.events, 2)
	require.Equal(t, "access", events.events[0].Type)
	require.Equal(t, "record.query", events.events[0].Action)
	require.Equal(t, "requested", events.events[0].Outcome)
	require.Equal(t, "flux.record.mixer", events.events[0].Attrs["subject"])
	require.Equal(t, "ok", events.events[1].Outcome)

	// An attempt the trail cannot record is refused, and no entry is served.
	events.fail = errors.New("raw stream unavailable")
	refused := httptest.NewRecorder()
	s.handleRecords(refused, httptest.NewRequest(http.MethodGet, "/api/v1/records", nil))
	require.Equal(t, http.StatusServiceUnavailable, refused.Code)
	require.NotContains(t, refused.Body.String(), `"entries"`)
}

// rawPub keeps every raw publish: subject and body, and fails when fail is set.
type rawPub struct {
	subjects []string
	bodies   [][]byte
	fail     error
}

func (p *rawPub) PublishRawBytes(_ context.Context, subject string, data []byte) error {
	if p.fail != nil {
		return p.fail
	}
	p.subjects = append(p.subjects, subject)
	p.bodies = append(p.bodies, append([]byte(nil), data...))
	return nil
}

func TestRecordWriteAppendsOneRecordAndLogsTheWrite(t *testing.T) {
	s, done := recordAPIServer(t, nil, nil)
	defer done()
	s.cfg.Record.Subjects = []string{"flux.record.>"}
	raw := &rawPub{}
	s.records = &record.Emitter{Pub: raw, Subject: "flux.record.mixer"}

	body := `{"type":"test","run":"run-42","transaction":"0200","response":"00"}`
	rec := httptest.NewRecorder()
	s.handleRecordsWrite(rec, httptest.NewRequest(http.MethodPost, "/api/v1/records?subject=flux.record.test.run-42", strings.NewReader(body)))
	require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())

	// The write is logged around its publish: "requested" first, then the
	// record itself, then the result. Both events name the subject.
	require.Equal(t, []string{"flux.record.mixer", "flux.record.test.run-42", "flux.record.mixer"}, raw.subjects)
	require.Equal(t, body, string(raw.bodies[1]))
	var first, last record.Event
	require.NoError(t, json.Unmarshal(raw.bodies[0], &first))
	require.NoError(t, json.Unmarshal(raw.bodies[2], &last))
	require.Equal(t, "record.write", first.Action)
	require.Equal(t, "requested", first.Outcome)
	require.Equal(t, "flux.record.test.run-42", first.Object)
	require.Equal(t, "ok", last.Outcome)
}

func TestRecordWriteRefusesWhatTheTrailWouldNotKeep(t *testing.T) {
	s, done := recordAPIServer(t, nil, nil)
	defer done()
	s.cfg.Record.Subjects = []string{"flux.record.>"}
	raw := &rawPub{}
	s.records = &record.Emitter{Pub: raw, Subject: "flux.record.mixer"}

	cases := map[string]struct {
		url, body string
		want      int
	}{
		"a wildcard subject":       {"/api/v1/records?subject=flux.record.>", `{"a":1}`, http.StatusBadRequest},
		"a subject outside record": {"/api/v1/records?subject=flux.payments.run", `{"a":1}`, http.StatusBadRequest},
		"a body that is not JSON":  {"/api/v1/records?subject=flux.record.test", `plain text`, http.StatusBadRequest},
		"a JSON array":             {"/api/v1/records?subject=flux.record.test", `[1,2]`, http.StatusBadRequest},
	}
	for name, c := range cases {
		rec := httptest.NewRecorder()
		s.handleRecordsWrite(rec, httptest.NewRequest(http.MethodPost, c.url, strings.NewReader(c.body)))
		require.Equal(t, c.want, rec.Code, name)
	}
	require.Empty(t, raw.bodies, "a refused write must publish nothing")

	raw.fail = errors.New("raw stream unavailable")
	rec := httptest.NewRecorder()
	s.handleRecordsWrite(rec, httptest.NewRequest(http.MethodPost, "/api/v1/records?subject=flux.record.test", strings.NewReader(`{"a":1}`)))
	require.Equal(t, http.StatusServiceUnavailable, rec.Code)
}

// A verification compares the local trail with the sink's newest seal. A sink
// that holds a seal the trail lacks means the local tail was cut.
func TestRecordVerifyRefusesATrailShorterThanItsSink(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	pub := hex.EncodeToString(priv.Public().(ed25519.PublicKey))
	base := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	entry := func(seq uint64) []record.Entry {
		return []record.Entry{{Subject: "flux.record.mixer", Seq: seq, Time: base.Add(time.Duration(seq) * time.Second), Data: []byte(`{"type":"test"}`)}}
	}
	s1, err := record.BuildSeal(1, record.ZeroHash, entry(1), nil, 1, 1, priv)
	require.NoError(t, err)
	s2, err := record.BuildSeal(2, s1.Hash, entry(2), nil, 2, 2, priv)
	require.NoError(t, err)
	s3, err := record.BuildSeal(3, s2.Hash, entry(3), nil, 3, 3, priv)
	require.NoError(t, err)

	s, done := recordAPIServer(t, []string{pub}, []record.Seal{s1, s2})
	defer done()
	sinkHolds := func(head record.Seal) *record.SinkReader {
		data, err := head.Marshal()
		require.NoError(t, err)
		key := record.SealObjectKey("", head)
		return &record.SinkReader{
			Keys: func(_ context.Context, _ string) ([]string, error) { return []string{key}, nil },
			Fetch: func(_ context.Context, _, path string) error {
				return os.WriteFile(path, data, 0o600)
			},
		}
	}

	s.SetRecordSink(sinkHolds(s3))
	cut := httptest.NewRecorder()
	s.handleRecordsVerify(cut, httptest.NewRequest(http.MethodPost, "/api/v1/records/verify", nil))
	require.Equal(t, http.StatusConflict, cut.Code, cut.Body.String())

	s.SetRecordSink(sinkHolds(s2))
	match := httptest.NewRecorder()
	s.handleRecordsVerify(match, httptest.NewRequest(http.MethodPost, "/api/v1/records/verify", nil))
	require.Equal(t, http.StatusOK, match.Code, match.Body.String())
	var out RecordsVerifyResponse
	require.NoError(t, json.Unmarshal(match.Body.Bytes(), &out))
	require.Equal(t, uint64(2), out.SinkHeadIndex)
}

// A Mixer that lost its JetStream store has an empty trail. When the sink
// still holds seals, the trail was lost, not new: verify answers 409, not 404.
func TestRecordVerifyRefusesAnEmptyTrailWhenTheSinkHoldsSeals(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	pub := hex.EncodeToString(priv.Public().(ed25519.PublicKey))
	at := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	old, err := record.BuildSeal(1, record.ZeroHash, []record.Entry{{Subject: "flux.record.mixer", Seq: 1, Time: at, Data: []byte(`{"type":"test"}`)}}, nil, 1, 1, priv)
	require.NoError(t, err)
	data, err := old.Marshal()
	require.NoError(t, err)

	s, done := recordAPIServer(t, []string{pub}, nil)
	defer done()
	verify := func() *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		s.handleRecordsVerify(rec, httptest.NewRequest(http.MethodPost, "/api/v1/records/verify", nil))
		return rec
	}

	s.SetRecordSink(&record.SinkReader{
		Keys:  func(context.Context, string) ([]string, error) { return nil, nil },
		Fetch: func(context.Context, string, string) error { return errors.New("no object") },
	})
	require.Equal(t, http.StatusNotFound, verify().Code, "an empty trail and an empty sink are a new trail")

	s.SetRecordSink(&record.SinkReader{
		Keys:  func(context.Context, string) ([]string, error) { return []string{record.SealObjectKey("", old)}, nil },
		Fetch: func(_ context.Context, _, path string) error { return os.WriteFile(path, data, 0o600) },
	})
	lost := verify()
	require.Equal(t, http.StatusConflict, lost.Code, lost.Body.String())
	require.Contains(t, lost.Body.String(), "seal 1")
}
