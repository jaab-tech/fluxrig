// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package tap

import (
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
)

// fakeViewer returns the view it holds, or err.
type fakeViewer struct {
	view View
	err  error
}

func (f *fakeViewer) TapView(_ *fluxmsg.FluxMsg, clear bool) (View, error) {
	v := f.view
	if clear {
		v.Fields = append([]Field(nil), v.Fields...)
		for i := range v.Fields {
			v.Fields[i].Masked = false
		}
	}
	return v, f.err
}

type sink struct {
	mu   sync.Mutex
	recs []Record
	subj []string
}

func (s *sink) publish(subject string, data []byte) error {
	var rec Record
	if err := json.Unmarshal(data, &rec); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recs = append(s.recs, rec)
	s.subj = append(s.subj, subject)
	return nil
}

func (s *sink) all() []Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Record(nil), s.recs...)
}

type clock struct{ t time.Time }

func (c *clock) now() time.Time          { return c.t }
func (c *clock) advance(d time.Duration) { c.t = c.t.Add(d) }

func testConfig() Config {
	return Config{MaxTTL: time.Minute, MaxRate: 1000, MaxRecordBytes: 1 << 16, PairTTL: 30 * time.Second, MaxPending: 100}
}

func newTestRack(cfg Config) (*Rack, *sink, *clock) {
	s := &sink{}
	c := &clock{t: time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)}
	r := NewRack("rack-a", cfg, s.publish)
	r.now = c.now
	return r, s, c
}

// lookupOf finds the gears of a test. Every gear has every port but "nope". A
// nil viewer is a gear that knows no spec.
func lookupOf(gears map[string]Viewer) Lookup {
	return func(g, p string) (Viewer, bool, bool) {
		v, ok := gears[g]
		return v, ok, ok && p != "nope"
	}
}

// split reads a "gear.port" point of a test.
func split(point string) (gear, port string) {
	gear, port, _ = strings.Cut(point, ".")
	return gear, port
}

func open1(t *testing.T, r *Rack, lookup Lookup, point string, ttl time.Duration, clear bool) Reply {
	t.Helper()
	gear, port := split(point)
	return r.Handle(Request{Op: OpOpen, Gear: gear, Port: port, TTLMillis: ttl.Milliseconds(), Clear: clear, ClearSet: true}, lookup)
}

// msg is a message with its own FluxID, as a gear emits it.
func msg() *fluxmsg.FluxMsg {
	m := fluxmsg.New()
	m.FluxID = uuid.New()
	return m
}

func TestOpenRefusals(t *testing.T) {
	r, _, _ := newTestRack(testConfig())
	lookup := lookupOf(map[string]Viewer{"codec": &fakeViewer{}, "plain": nil})

	cases := []struct {
		name string
		req  Request
		code string
	}{
		{"no gear", Request{Op: OpOpen, Port: "in", TTLMillis: 1000}, CodeBadRequest},
		{"no port", Request{Op: OpOpen, Gear: "codec", TTLMillis: 1000}, CodeBadRequest},
		{"no ttl", Request{Op: OpOpen, Gear: "codec", Port: "in"}, CodeBadRequest},
		{"unknown op", Request{Op: "peek", Gear: "codec", Port: "in"}, CodeBadRequest},
		{"unknown gear", Request{Op: OpOpen, Gear: "nope", Port: "in", TTLMillis: 1000}, CodeUnknownGear},
		{"unknown port", Request{Op: OpOpen, Gear: "plain", Port: "nope", TTLMillis: 1000}, CodeUnknownPort},
		{"clear not allowed", Request{Op: OpOpen, Gear: "codec", Port: "in", TTLMillis: 1000, Clear: true, ClearSet: true}, CodeClearNotAllowed},
		{"close without a port", Request{Op: OpClose, Gear: "codec"}, CodeBadRequest},
	}
	for _, tc := range cases {
		rep := r.Handle(tc.req, lookup)
		if rep.OK || rep.Code != tc.code {
			t.Errorf("%s: got ok=%v code=%q, want refusal %q", tc.name, rep.OK, rep.Code, tc.code)
		}
	}
	if r.Active("codec", "in") || r.Active("plain", "nope") {
		t.Fatal("a refused request opened a tap")
	}
}

func TestOpenCapsTTLAndRenews(t *testing.T) {
	r, _, c := newTestRack(testConfig())
	lookup := lookupOf(map[string]Viewer{"codec": &fakeViewer{}})

	rep := open1(t, r, lookup, "codec.in", time.Hour, false)
	if !rep.OK || len(rep.Taps) != 1 {
		t.Fatalf("open: %+v", rep)
	}
	if want := c.t.Add(time.Minute); !rep.Taps[0].Expires.Equal(want) {
		t.Fatalf("expires %v, want the cap %v", rep.Taps[0].Expires, want)
	}
	c.advance(50 * time.Second)
	rep = open1(t, r, lookup, "codec.in", 30*time.Second, false)
	if want := c.t.Add(30 * time.Second); !rep.Taps[0].Expires.Equal(want) {
		t.Fatalf("renewal expires %v, want %v", rep.Taps[0].Expires, want)
	}
}

// The Mixer records an opening once. A renewal says so, and a change of the
// clear setting or a tap that already expired counts as a new opening.
func TestOpenSaysWhetherItRenewed(t *testing.T) {
	cfg := testConfig()
	cfg.AllowClear = true
	r, _, c := newTestRack(cfg)
	lookup := lookupOf(map[string]Viewer{"codec": &fakeViewer{}})

	if rep := open1(t, r, lookup, "codec.in", time.Minute, false); rep.Taps[0].Renewed {
		t.Fatalf("the first open says it renewed: %+v", rep)
	}
	if rep := open1(t, r, lookup, "codec.in", time.Minute, false); !rep.Taps[0].Renewed {
		t.Fatalf("a second open of an open tap does not say it renewed: %+v", rep)
	}
	if rep := open1(t, r, lookup, "codec.in", time.Minute, true); rep.Taps[0].Renewed {
		t.Fatalf("an open that turns on clear values says it renewed: %+v", rep)
	}
	c.advance(2 * time.Minute)
	if rep := open1(t, r, lookup, "codec.in", time.Minute, true); rep.Taps[0].Renewed {
		t.Fatalf("an open after the expiry says it renewed: %+v", rep)
	}
}

func TestExpiredTapPublishesNothing(t *testing.T) {
	r, s, c := newTestRack(testConfig())
	lookup := lookupOf(map[string]Viewer{"codec": &fakeViewer{view: View{MTI: "0100"}}})
	open1(t, r, lookup, "codec.in", time.Second, false)

	r.Observe("codec", "in", In, msg())
	c.advance(time.Second)
	r.Observe("codec", "in", In, msg())

	if got := len(s.all()); got != 1 {
		t.Fatalf("published %d records, want 1: the second came after the expiry", got)
	}
	if r.Active("codec", "in") {
		t.Fatal("an expired tap is still active")
	}
	if rep := r.Handle(Request{Op: OpList}, lookup); len(rep.Taps) != 0 {
		t.Fatalf("list after expiry: %+v", rep.Taps)
	}
}

func TestUntappedGearPublishesNothing(t *testing.T) {
	r, s, _ := newTestRack(testConfig())
	r.Observe("codec", "in", In, msg())
	if len(s.all()) != 0 {
		t.Fatal("a gear with no tap published a record")
	}
}

func TestRecordCarriesTheView(t *testing.T) {
	r, s, _ := newTestRack(testConfig())
	v := &fakeViewer{view: View{
		Protocol: "iso8583", SpecID: "ref", SpecVersion: "3.1.0", SpecHash: "abc", MTI: "0100",
		Fields: []Field{{ID: 2, Alias: "pan", Value: "411111******1111", Masked: true}},
		Raw:    []byte{0x01, 0xab},
	}}
	lookup := lookupOf(map[string]Viewer{"codec": v})
	open1(t, r, lookup, "codec.out", time.Minute, false)
	m := msg()
	r.Observe("codec", "out", Out, m)

	recs := s.all()
	if len(recs) != 1 {
		t.Fatalf("records: %d", len(recs))
	}
	rec := recs[0]
	if s.subj[0] != "flux.tap.rack-a.codec.out" {
		t.Errorf("subject %q", s.subj[0])
	}
	if rec.Rack != "rack-a" || rec.Gear != "codec" || rec.Port != "out" || rec.Direction != Out || rec.MsgID != m.FluxID.String() {
		t.Errorf("identity: %+v", rec)
	}
	if rec.MTI != "0100" || rec.SpecHash != "abc" || rec.RawHex != "01ab" || len(rec.Fields) != 1 || !rec.Fields[0].Masked {
		t.Errorf("view: %+v", rec)
	}
	if rec.Clear {
		t.Error("a masked tap says clear")
	}
}

func TestClearTapWhenAllowed(t *testing.T) {
	cfg := testConfig()
	cfg.AllowClear = true
	r, s, _ := newTestRack(cfg)
	v := &fakeViewer{view: View{Fields: []Field{{ID: 2, Value: "4111111111111111", Masked: true}}}}
	lookup := lookupOf(map[string]Viewer{"codec": v})
	if rep := open1(t, r, lookup, "codec.in", time.Minute, true); !rep.OK || !rep.Taps[0].Clear {
		t.Fatalf("clear open: %+v", rep)
	}
	r.Observe("codec", "in", In, msg())
	rec := s.all()[0]
	if !rec.Clear || rec.Fields[0].Masked {
		t.Fatalf("clear record: %+v", rec)
	}
}

func TestViewErrorIsReported(t *testing.T) {
	r, s, _ := newTestRack(testConfig())
	lookup := lookupOf(map[string]Viewer{"codec": &fakeViewer{err: errors.New("cannot unpack")}})
	open1(t, r, lookup, "codec.in", time.Minute, false)
	r.Observe("codec", "in", In, msg())
	if rec := s.all()[0]; rec.Error != "cannot unpack" || len(rec.Fields) != 0 {
		t.Fatalf("record: %+v", rec)
	}
}

func TestRateCapDropsAndCounts(t *testing.T) {
	cfg := testConfig()
	cfg.MaxRate = 2
	r, s, c := newTestRack(cfg)
	lookup := lookupOf(map[string]Viewer{"codec": &fakeViewer{}})
	open1(t, r, lookup, "codec.in", time.Minute, false)

	for i := 0; i < 5; i++ {
		r.Observe("codec", "in", In, msg())
	}
	if got := len(s.all()); got != 2 {
		t.Fatalf("published %d in one instant, want the cap of 2", got)
	}
	c.advance(time.Second)
	r.Observe("codec", "in", In, msg())
	recs := s.all()
	if len(recs) != 3 || recs[2].Dropped != 3 {
		t.Fatalf("after a second: %d records, dropped %d; want 3 and 3", len(recs), recs[len(recs)-1].Dropped)
	}
}

func TestPairsReplyWithRequest(t *testing.T) {
	r, s, c := newTestRack(testConfig())
	req := &fakeViewer{view: View{MTI: "0100", Flow: FlowRequest, PairsWith: "0110", Key: "000123|T1"}}
	rep := &fakeViewer{view: View{MTI: "0110", Flow: FlowResponse, PairsWith: "0100", Key: "000123|T1"}}
	other := &fakeViewer{view: View{MTI: "0810", Flow: FlowResponse, PairsWith: "0800", Key: "000123|T1"}}
	lookup := lookupOf(map[string]Viewer{"enc": req, "dec": rep, "net": other})
	for _, p := range []string{"enc.in", "enc.out", "dec.out", "net.out"} {
		open1(t, r, lookup, p, time.Minute, false)
	}

	first := msg()
	r.Observe("enc", "in", In, first)
	c.advance(5 * time.Millisecond)
	r.Observe("enc", "out", Out, first) // the same request seen again: its first sighting counts
	c.advance(20 * time.Millisecond)
	r.Observe("dec", "out", Out, msg())
	r.Observe("net", "out", Out, msg()) // another MTI pair with the same key: no pair

	recs := s.all()
	if got := recs[2]; got.RequestID != first.FluxID.String() || got.RoundTripMicros != 25000 {
		t.Fatalf("reply: request %q round trip %d; want %q and 25000", got.RequestID, got.RoundTripMicros, first.FluxID)
	}
	if recs[3].RequestID != "" {
		t.Fatalf("an 0810 paired with an 0100: %+v", recs[3])
	}
}

// Messages without a FluxID are not taken for one another: two such requests
// wait apart, and each reply takes one of them.
func TestMessagesWithoutIDPairOneForOne(t *testing.T) {
	r, s, c := pairRack(t)
	r.Observe("enc", "out", Out, fluxmsg.New())
	c.advance(10 * time.Millisecond)
	r.Observe("enc", "out", Out, fluxmsg.New())
	if r.waiting != 2 {
		t.Fatalf("%d requests waiting, want 2", r.waiting)
	}
	c.advance(10 * time.Millisecond)
	r.Observe("dec", "out", Out, fluxmsg.New())
	r.Observe("dec", "out", Out, fluxmsg.New())
	recs := s.all()
	if recs[2].RoundTripMicros != 20000 || recs[3].RoundTripMicros != 10000 || recs[2].RequestID != "" {
		t.Fatalf("round trips %d and %d, request %q; want 20000, 10000 and no request id",
			recs[2].RoundTripMicros, recs[3].RoundTripMicros, recs[2].RequestID)
	}
	if r.waiting != 0 {
		t.Fatalf("%d requests still waiting, want none", r.waiting)
	}
}

func TestPairExpires(t *testing.T) {
	r, s, c := newTestRack(testConfig())
	req := &fakeViewer{view: View{MTI: "0100", Flow: FlowRequest, PairsWith: "0110", Key: "k"}}
	rep := &fakeViewer{view: View{MTI: "0110", Flow: FlowResponse, PairsWith: "0100", Key: "k"}}
	lookup := lookupOf(map[string]Viewer{"enc": req, "dec": rep})
	open1(t, r, lookup, "enc.in", time.Minute, false)
	open1(t, r, lookup, "dec.out", time.Minute, false)

	r.Observe("enc", "in", In, msg())
	c.advance(30 * time.Second)
	r.Observe("dec", "out", Out, msg())
	if got := s.all()[1]; got.RequestID != "" {
		t.Fatalf("a reply paired after the pair TTL: %+v", got)
	}
}

func TestPendingIsBounded(t *testing.T) {
	cfg := testConfig()
	cfg.MaxPending = 2
	r, _, _ := newTestRack(cfg)
	for i, k := range []string{"a", "b", "c"} {
		r.remember(k, string(rune('x'+i)), r.now())
	}
	if r.waiting != 2 {
		t.Fatalf("pending holds %d, want the cap of 2", r.waiting)
	}
}

// pairRack opens a request gear and a reply gear whose messages share one key.
func pairRack(t *testing.T) (*Rack, *sink, *clock) {
	t.Helper()
	r, s, c := newTestRack(testConfig())
	req := &fakeViewer{view: View{MTI: "0200", Flow: FlowRequest, PairsWith: "0210", Key: "000001|T1"}}
	rep := &fakeViewer{view: View{MTI: "0210", Flow: FlowResponse, PairsWith: "0200", Key: "000001|T1"}}
	lookup := lookupOf(map[string]Viewer{"enc": req, "dec": rep, "sink": rep})
	for _, p := range []string{"enc.out", "dec.out", "sink.in"} {
		open1(t, r, lookup, p, time.Minute, false)
	}
	return r, s, c
}

// Two requests with the same key each get their own reply and their own round
// trip, measured from when each was seen.
func TestEachRequestPairsWithItsOwnReply(t *testing.T) {
	r, s, c := pairRack(t)
	a, b := msg(), msg()
	r.Observe("enc", "out", Out, a)
	c.advance(10 * time.Millisecond)
	r.Observe("enc", "out", Out, b)
	c.advance(15 * time.Millisecond)
	r.Observe("dec", "out", Out, msg())
	c.advance(5 * time.Millisecond)
	r.Observe("dec", "out", Out, msg())

	recs := s.all()
	if got := recs[2]; got.RequestID != a.FluxID.String() || got.RoundTripMicros != 25000 {
		t.Fatalf("first reply: request %q round trip %d; want the first request and 25000", got.RequestID, got.RoundTripMicros)
	}
	if got := recs[3]; got.RequestID != b.FluxID.String() || got.RoundTripMicros != 20000 {
		t.Fatalf("second reply: request %q round trip %d; want the second request and 20000", got.RequestID, got.RoundTripMicros)
	}
}

// A reply that names its request pairs with it, even when it overtakes the
// reply of an older request.
func TestReplyNamingItsRequestPairsWithIt(t *testing.T) {
	r, s, c := pairRack(t)
	a, b := msg(), msg()
	r.Observe("enc", "out", Out, a)
	c.advance(10 * time.Millisecond)
	r.Observe("enc", "out", Out, b)
	c.advance(5 * time.Millisecond)
	toB := msg()
	toB.RefFluxID = b.FluxID
	r.Observe("dec", "out", Out, toB)
	c.advance(20 * time.Millisecond)
	r.Observe("dec", "out", Out, msg())

	recs := s.all()
	if got := recs[2]; got.RequestID != b.FluxID.String() || got.RoundTripMicros != 5000 {
		t.Fatalf("the reply to b: request %q round trip %d; want b and 5000", got.RequestID, got.RoundTripMicros)
	}
	if got := recs[3]; got.RequestID != a.FluxID.String() || got.RoundTripMicros != 35000 {
		t.Fatalf("the next reply: request %q round trip %d; want a and 35000", got.RequestID, got.RoundTripMicros)
	}
}

// A reply seen by a second gear reports the pair and the round trip it had at
// the first one, and does not take another request.
func TestSameReplyAtTwoGearsKeepsItsPair(t *testing.T) {
	r, s, c := pairRack(t)
	a, b := msg(), msg()
	r.Observe("enc", "out", Out, a)
	r.Observe("enc", "out", Out, b)
	c.advance(25 * time.Millisecond)
	reply := msg()
	r.Observe("dec", "out", Out, reply)
	c.advance(3 * time.Millisecond)
	r.Observe("sink", "in", In, reply)

	recs := s.all()
	for _, got := range recs[2:4] {
		if got.RequestID != a.FluxID.String() || got.RoundTripMicros != 25000 {
			t.Fatalf("%s: request %q round trip %d; want a and 25000 at both gears", got.Gear, got.RequestID, got.RoundTripMicros)
		}
	}
	if r.waiting != 1 {
		t.Fatalf("%d requests waiting, want b alone", r.waiting)
	}
}

// A request whose reply never came does not take the reply of a later one once
// it has expired.
func TestExpiredRequestIsSkipped(t *testing.T) {
	r, s, c := pairRack(t)
	lost := msg()
	r.Observe("enc", "out", Out, lost)
	c.advance(31 * time.Second) // past the pair TTL, inside the tap's
	later := msg()
	r.Observe("enc", "out", Out, later)
	c.advance(10 * time.Millisecond)
	r.Observe("dec", "out", Out, msg())
	if got := s.all()[2]; got.RequestID != later.FluxID.String() || got.RoundTripMicros != 10000 {
		t.Fatalf("reply: request %q round trip %d; want the later request and 10000", got.RequestID, got.RoundTripMicros)
	}
}

func TestOversizedRecordIsTruncated(t *testing.T) {
	cfg := testConfig()
	cfg.MaxRecordBytes = 600
	r, s, _ := newTestRack(cfg)
	fields := []Field{{ID: 48, Value: strings.Repeat("x", 300)}}
	v := &fakeViewer{view: View{MTI: "0100", Fields: fields, Raw: make([]byte, 400)}}
	lookup := lookupOf(map[string]Viewer{"codec": v})
	open1(t, r, lookup, "codec.in", time.Minute, false)
	r.Observe("codec", "in", In, msg())

	rec := s.all()[0]
	if !rec.Truncated || rec.RawHex != "" || !rec.RawWithheld {
		t.Fatalf("record not cut to the cap: truncated=%v raw=%d withheld=%v", rec.Truncated, len(rec.RawHex), rec.RawWithheld)
	}
	if len(rec.Fields) != 1 {
		t.Fatalf("the fields fit once the raw frame is gone, and were dropped: %+v", rec)
	}
}

func TestRebindClosesGoneGearsAndPorts(t *testing.T) {
	r, _, _ := newTestRack(testConfig())
	lookup := lookupOf(map[string]Viewer{"a": &fakeViewer{}, "b": &fakeViewer{}})
	open1(t, r, lookup, "a.in", time.Minute, false)
	open1(t, r, lookup, "a.reply", time.Minute, false)
	open1(t, r, lookup, "b.out", time.Minute, false)

	r.Rebind(func(g, p string) (Viewer, bool, bool) {
		if g != "a" {
			return nil, false, false
		}
		return nil, true, p == "in"
	})
	if !r.Active("a", "in") || r.Active("a", "reply") || r.Active("b", "out") {
		t.Fatalf("after rebind: a.in=%v a.reply=%v b.out=%v; want only a.in open",
			r.Active("a", "in"), r.Active("a", "reply"), r.Active("b", "out"))
	}
}

func TestCloseAndList(t *testing.T) {
	r, _, _ := newTestRack(testConfig())
	lookup := lookupOf(map[string]Viewer{"a": &fakeViewer{}, "b": &fakeViewer{}})
	open1(t, r, lookup, "b.out", time.Minute, false)
	open1(t, r, lookup, "a.out", time.Minute, false)
	open1(t, r, lookup, "a.in", time.Minute, false)

	rep := r.Handle(Request{Op: OpList}, lookup)
	if len(rep.Taps) != 3 || rep.Taps[0].Port != "in" || rep.Taps[1].Gear != "a" || rep.Taps[1].Port != "out" || rep.Taps[2].Gear != "b" {
		t.Fatalf("list: %+v, want a.in, a.out, b.out", rep.Taps)
	}
	if rep = r.Handle(Request{Op: OpClose, Gear: "a", Port: "out"}, lookup); !rep.OK || r.Active("a", "out") {
		t.Fatalf("close: %+v active=%v", rep, r.Active("a", "out"))
	}
	if !r.Active("a", "in") {
		t.Fatal("closing a.out closed a.in")
	}
	r.CloseAll()
	if r.Active("b", "out") || r.Active("a", "in") {
		t.Fatal("CloseAll left a tap open")
	}
}

func TestSubjects(t *testing.T) {
	if got := CtrlSubject("rack.a"); got != "flux.tapctl.rack_a" {
		t.Errorf("CtrlSubject: %q", got)
	}
	if got := Subject("rack-a", "codec.x", "out"); got != "flux.tap.rack-a.codec_x.out" {
		t.Errorf("Subject: %q", got)
	}
	if got := RackSubjects("rack-a"); got != "flux.tap.rack-a.>" {
		t.Errorf("RackSubjects: %q", got)
	}
}

// No setting turns a cap off: a value that is not positive takes the default.
func TestConfigDefaults(t *testing.T) {
	r := NewRack("r", Config{MaxRate: -1}, func(string, []byte) error { return nil })
	c := r.cfg
	if c.MaxTTL != DefaultMaxTTL || c.MaxRate != DefaultMaxRate || c.MaxRecordBytes != DefaultMaxRecordBytes ||
		c.PairTTL != DefaultPairTTL || c.MaxPending != DefaultMaxPending {
		t.Fatalf("defaults: %+v", c)
	}
}

// A renewal that does not set clear leaves the tap clear or masked: a viewer
// that renews a tap does not change what another one sees. A new tap that
// does not set it is masked.
func TestARenewalWithoutClearLeavesIt(t *testing.T) {
	cfg := testConfig()
	cfg.AllowClear = true
	r, _, c := newTestRack(cfg)
	lookup := lookupOf(map[string]Viewer{"codec": sensitiveViewer()})
	renew := func() Reply {
		return r.Handle(Request{Op: OpOpen, Gear: "codec", Port: "in", TTLMillis: time.Minute.Milliseconds()}, lookup)
	}
	if rep := renew(); !rep.OK || rep.Taps[0].Clear {
		t.Fatalf("a new tap without clear: %+v, want masked", rep)
	}
	if rep := open1(t, r, lookup, "codec.in", time.Minute, true); rep.Taps[0].Renewed || !rep.Taps[0].Clear {
		t.Fatalf("clear set: %+v, want a clear tap, recorded as an opening", rep)
	}
	if rep := renew(); !rep.Taps[0].Renewed || !rep.Taps[0].Clear {
		t.Fatalf("renewal without clear: %+v, want a plain renewal that stays clear", rep)
	}
	if rep := open1(t, r, lookup, "codec.in", time.Minute, false); rep.Taps[0].Renewed || rep.Taps[0].Clear {
		t.Fatalf("clear unset: %+v, want masked, recorded as an opening", rep)
	}
	open1(t, r, lookup, "codec.in", time.Minute, true)
	c.advance(2 * time.Minute)
	if rep := renew(); rep.Taps[0].Clear {
		t.Fatalf("open after expiry: %+v, want masked", rep)
	}
}
