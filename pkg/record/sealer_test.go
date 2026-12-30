// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package record_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/jaab-tech/fluxrig/pkg/record"
)

// streamAndSeal starts a JetStream server with the two streams of the trail and
// returns a store bound to them.
func streamAndSeal(t *testing.T) (context.Context, *record.Store, jetstream.JetStream) {
	t.Helper()
	srv, err := natsserver.NewServer(&natsserver.Options{
		Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true,
	})
	if err != nil {
		t.Fatalf("start nats: %v", err)
	}
	t.Cleanup(srv.Shutdown)
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		t.Fatal("nats did not become ready")
	}
	if errJS := srv.EnableJetStream(&natsserver.JetStreamConfig{StoreDir: t.TempDir()}); errJS != nil {
		t.Fatalf("enable jetstream: %v", errJS)
	}

	nc, err := nats.Connect(srv.ClientURL())
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	ctx := context.Background()

	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name: "flux-record", Subjects: []string{"flux.record.>"},
		Storage: jetstream.FileStorage, Retention: jetstream.LimitsPolicy,
		MaxAge: 24 * time.Hour,
	}); err != nil {
		t.Fatalf("create raw stream: %v", err)
	}
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{
		Name: "flux-record-seals", Subjects: []string{"flux.record-seal"},
		Storage: jetstream.FileStorage, Retention: jetstream.LimitsPolicy,
	}); err != nil {
		t.Fatalf("create seal stream: %v", err)
	}
	return ctx, record.NewStore(js, "flux-record", "flux-record-seals", "flux.record-seal"), js
}

func publish(t *testing.T, ctx context.Context, js jetstream.JetStream, subject, payload string) {
	t.Helper()
	if _, err := js.Publish(ctx, subject, []byte(payload)); err != nil {
		t.Fatalf("publish %s: %v", subject, err)
	}
}

func TestSealerAppendsAChainThatVerifies(t *testing.T) {
	ctx, st, js := streamAndSeal(t)
	priv := key(t)
	held := true

	sealer := &record.Sealer{
		Store:           st,
		Signer:          priv,
		Interval:        time.Minute,
		MaxBatchBytes:   4096,
		MaxBatchEntries: 10,
		Held:            func() bool { return held },
	}

	publish(t, ctx, js, "flux.record.mixer", `{"type":"management","action":"a","actor":"ops"}`)
	publish(t, ctx, js, "flux.record.mixer", `{"type":"management","action":"b","actor":"ops"}`)
	if err := sealer.SealOnce(ctx); err != nil {
		t.Fatalf("seal 1: %v", err)
	}

	publish(t, ctx, js, "flux.record.payments", `{"type":"data","action":"pay","actor_id":"9"}`)
	if err := sealer.SealOnce(ctx); err != nil {
		t.Fatalf("seal 2: %v", err)
	}

	seals, err := st.Seals(ctx, 0)
	if err != nil {
		t.Fatalf("read seals: %v", err)
	}
	if len(seals) != 2 {
		t.Fatalf("got %d seals, want 2", len(seals))
	}
	if seals[1].PrevHash != seals[0].Hash {
		t.Fatal("the second seal does not chain to the first")
	}
	if seals[0].Count != 2 || seals[1].Count != 1 {
		t.Fatalf("counts = %d, %d, want 2, 1", seals[0].Count, seals[1].Count)
	}
	if err := record.VerifyChain(seals); err != nil {
		t.Fatalf("verify: %v", err)
	}

	// A third call with nothing new must not append an empty seal.
	if err := sealer.SealOnce(ctx); err == nil {
		t.Fatal("a quiet stream produced a seal")
	}
	seals, _ = st.Seals(ctx, 0)
	if len(seals) != 2 {
		t.Fatalf("a quiet stream added a seal: %d", len(seals))
	}
}

func TestSealerDoesNothingWithoutTheLease(t *testing.T) {
	ctx, st, js := streamAndSeal(t)
	publish(t, ctx, js, "flux.record.mixer", `{"type":"management","action":"a"}`)

	sealer := &record.Sealer{
		Store:  st,
		Signer: key(t),
		Held:   func() bool { return false },
	}
	if err := sealer.SealOnce(ctx); err != nil {
		t.Fatalf("seal without the lease returned %v", err)
	}
	seals, _ := st.Seals(ctx, 0)
	if len(seals) != 0 {
		t.Fatal("a Mixer without the lease sealed a batch")
	}
}

func TestSealerRefusesWithoutASigner(t *testing.T) {
	ctx, st, js := streamAndSeal(t)
	publish(t, ctx, js, "flux.record.mixer", `{"type":"management"}`)
	sealer := &record.Sealer{Store: st, Held: func() bool { return true }}
	if err := sealer.SealOnce(ctx); err == nil {
		t.Fatal("a sealer without a key sealed")
	}
}

func TestSealerBoundsOneBatch(t *testing.T) {
	ctx, st, js := streamAndSeal(t)
	for i := 0; i < 5; i++ {
		publish(t, ctx, js, "flux.record.mixer", `{"type":"management","action":"a"}`)
	}
	sealer := &record.Sealer{
		Store:           st,
		Signer:          key(t),
		MaxBatchEntries: 2,
		Held:            func() bool { return true },
	}
	if err := sealer.SealOnce(ctx); err != nil {
		t.Fatalf("seal: %v", err)
	}
	seals, _ := st.Seals(ctx, 0)
	if len(seals) != 1 || seals[0].Count != 2 {
		t.Fatalf("first batch = %+v, want one seal of 2 entries", seals)
	}
	// The next batch starts after the one just sealed, so nothing repeats.
	if err := sealer.SealOnce(ctx); err != nil {
		t.Fatalf("seal 2: %v", err)
	}
	seals, _ = st.Seals(ctx, 0)
	if len(seals) != 2 || seals[1].Count != 2 || seals[1].FirstSeq <= seals[0].LastSeq {
		t.Fatalf("second batch = %+v", seals[1])
	}
}

func TestSealerRecordsExpiredSequenceRanges(t *testing.T) {
	ctx, st, js := streamAndSeal(t)
	for i := 0; i < 4; i++ {
		publish(t, ctx, js, "flux.record.mixer", `{"type":"management","action":"a"}`)
	}
	raw, err := js.Stream(ctx, "flux-record")
	if err != nil {
		t.Fatal(err)
	}
	// Simulate retention removing the second sequence before the sealer reads.
	deleteErr := raw.DeleteMsg(ctx, 2)
	if deleteErr != nil {
		t.Fatal(deleteErr)
	}
	sealer := &record.Sealer{Store: st, Signer: key(t), Held: func() bool { return true }}
	sealErr := sealer.SealOnce(ctx)
	if sealErr != nil {
		t.Fatalf("seal: %v", sealErr)
	}
	seals, err := st.Seals(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	verifyErr := record.VerifyChain(seals)
	if verifyErr != nil {
		t.Fatalf("verify gap seal: %v", verifyErr)
	}
	if len(seals) != 1 || len(seals[0].Missing) != 1 || seals[0].Missing[0] != (record.SequenceRange{From: 2, To: 2}) {
		t.Fatalf("missing range was not sealed: %+v", seals)
	}
}

func TestSealerWritesGapOnlySealAfterRawRetentionExpiresAllRecords(t *testing.T) {
	ctx, st, js := streamAndSeal(t)
	for i := 0; i < 2; i++ {
		publish(t, ctx, js, "flux.record.mixer", `{"type":"management","action":"a"}`)
	}
	raw, err := js.Stream(ctx, "flux-record")
	if err != nil {
		t.Fatal(err)
	}
	for seq := uint64(1); seq <= 2; seq++ {
		deleteErr := raw.DeleteMsg(ctx, seq)
		if deleteErr != nil {
			t.Fatal(deleteErr)
		}
	}
	sealer := &record.Sealer{Store: st, Signer: key(t), Held: func() bool { return true }}
	sealErr := sealer.SealOnce(ctx)
	if sealErr != nil {
		t.Fatalf("seal retention gap: %v", sealErr)
	}
	seals, err := st.Seals(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	verifyErr := record.VerifyChain(seals)
	if verifyErr != nil {
		t.Fatalf("verify gap-only chain: %v", verifyErr)
	}
	if len(seals) != 1 || seals[0].Count != 0 || len(seals[0].Missing) != 1 {
		t.Fatalf("gap-only seal = %+v", seals)
	}
}

func TestSealedEntriesReachTheQueryAndTheSink(t *testing.T) {
	ctx, st, js := streamAndSeal(t)
	publish(t, ctx, js, "flux.record.mixer", `{"type":"management","action":"scenario.import","actor":"ops","attrs":{"scenario":"pay"}}`)

	sink := &captureSink{}
	sealer := &record.Sealer{
		Store:      st,
		Signer:     key(t),
		Held:       func() bool { return true },
		Sink:       sink,
		Checkpoint: &memoryCheckpoint{},
		SinkID:     "capture",
	}
	if err := sealer.SealOnce(ctx); err != nil {
		t.Fatalf("seal: %v", err)
	}

	seals, _ := st.Seals(ctx, 0)
	got, err := record.Query(seals, record.Filter{Attrs: map[string]string{"scenario": "pay"}})
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("attribute query returned %d entries", len(got))
	}
	if len(sink.seals) != 1 {
		t.Fatalf("the sink took %d seals, want 1", len(sink.seals))
	}
	var back record.Seal
	if err := json.Unmarshal(sink.bytes[0], &back); err != nil {
		t.Fatalf("the sink object is not a seal: %v", err)
	}
	if err := record.VerifyChain([]record.Seal{back}); err != nil {
		t.Fatalf("the sink object does not verify: %v", err)
	}
	if got := sink.keys[0]; got != record.SealObjectKey("records", seals[0]) {
		t.Fatalf("sink key = %q", got)
	}
}

func TestSealerRetriesSinkFailureAndKeepsCheckpoint(t *testing.T) {
	ctx, st, js := streamAndSeal(t)
	publish(t, ctx, js, "flux.record.mixer", `{"type":"management","action":"a"}`)
	sink := &captureSink{failuresLeft: 1}
	checkpoint := &memoryCheckpoint{}
	// One key for the whole run: the replacement Mixer signs with the same
	// identity the checkpoint was written under.
	priv := key(t)
	signerID, err := record.SigningKeyID(priv)
	if err != nil {
		t.Fatalf("signer id: %v", err)
	}
	newSealer := func() *record.Sealer {
		return &record.Sealer{
			Store: st, Signer: priv, Held: func() bool { return true },
			Sink: sink, Checkpoint: checkpoint, SinkID: "remote-a",
			TrustedSigners: []string{signerID},
		}
	}
	sealer := newSealer()
	if err := sealer.SealOnce(ctx); err != nil {
		t.Fatalf("the canonical seal should survive a sink outage: %v", err)
	}
	if checkpoint.found {
		t.Fatal("sink checkpoint advanced when the sink refused the seal")
	}
	if err := sealer.SealOnce(ctx); !errors.Is(err, record.ErrNothingToSeal) {
		t.Fatalf("retry with no raw records = %v", err)
	}
	if !checkpoint.found || checkpoint.index != 1 || sink.accepted != 1 {
		t.Fatalf("sink checkpoint=%+v, accepted=%d", checkpoint, sink.accepted)
	}
	// The replacement Mixer reads its local checkpoint and does not resend
	// history already confirmed by an idempotent sink.
	if err := newSealer().SealOnce(ctx); !errors.Is(err, record.ErrNothingToSeal) {
		t.Fatalf("restart with no new raw records = %v", err)
	}
	if sink.accepted != 1 {
		t.Fatalf("restart resent an acknowledged seal, accepted=%d", sink.accepted)
	}
}

// captureSink records what a sink would have written, so the test checks the
// object a bucket would hold.
type captureSink struct {
	keys         []string
	bytes        [][]byte
	seals        []record.Seal
	failuresLeft int
	accepted     int
}

type memoryCheckpoint struct {
	index, lastSeq uint64
	hash           string
	found          bool
}

func (m *memoryCheckpoint) LoadRecordSinkCheckpoint(_ context.Context, _ string) (uint64, uint64, string, bool, error) {
	return m.index, m.lastSeq, m.hash, m.found, nil
}

func (m *memoryCheckpoint) SaveRecordSinkCheckpoint(_ context.Context, _ string, index, lastSeq uint64, hash string) error {
	m.index, m.lastSeq, m.hash, m.found = index, lastSeq, hash, true
	return nil
}

func (c *captureSink) PutSeal(_ context.Context, seal record.Seal, data []byte) error {
	if c.failuresLeft > 0 {
		c.failuresLeft--
		return errors.New("temporary sink outage")
	}
	c.keys = append(c.keys, record.SealObjectKey("records", seal))
	c.bytes = append(c.bytes, data)
	c.seals = append(c.seals, seal)
	c.accepted++
	return nil
}

// A raw record that is not one JSON object is left out of the seal. Its
// sequence is stated as missing, so the chain says what the trail did not keep.
func TestSealerLeavesOutRecordsThatAreNotOneJSONObject(t *testing.T) {
	ctx, st, js := streamAndSeal(t)
	publish(t, ctx, js, "flux.record.mixer", `{"type":"management","action":"a"}`)
	publish(t, ctx, js, "flux.record.mixer", `plain text, not JSON`)
	publish(t, ctx, js, "flux.record.mixer", `[1,2,3]`)
	publish(t, ctx, js, "flux.record.mixer", `{"type":"management","action":"b"}`)
	sealer := &record.Sealer{Store: st, Signer: key(t), Held: func() bool { return true }}
	if err := sealer.SealOnce(ctx); err != nil {
		t.Fatalf("seal: %v", err)
	}
	seal, ok, err := st.LastSeal(ctx)
	if err != nil || !ok {
		t.Fatalf("last seal ok=%v err=%v", ok, err)
	}
	if seal.Count != 2 {
		t.Fatalf("entries in seal = %d, want the two JSON objects", seal.Count)
	}
	want := []record.SequenceRange{{From: 2, To: 3}}
	if len(seal.Missing) != 1 || seal.Missing[0] != want[0] {
		t.Fatalf("missing = %+v, want %+v", seal.Missing, want)
	}
	if err := record.VerifyChain([]record.Seal{seal}); err != nil {
		t.Fatalf("the seal with rejected records must still verify: %v", err)
	}
}
