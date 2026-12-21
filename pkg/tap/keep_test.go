// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package tap

import (
	"testing"
	"time"
)

// bySubject splits what a sink received by the subject it went to.
func (s *sink) bySubject(subject string) []Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Record
	for i, subj := range s.subj {
		if subj == subject {
			out = append(out, s.recs[i])
		}
	}
	return out
}

func openKeep(t *testing.T, r *Rack, lookup Lookup, point string, clear bool, keep time.Duration, keepClear bool) Reply {
	t.Helper()
	gear, port := split(point)
	rep := r.Handle(Request{
		Op: OpOpen, Gear: gear, Port: port, TTLMillis: time.Minute.Milliseconds(), Clear: clear, ClearSet: true,
		KeepMillis: keep.Milliseconds(), KeepClear: keepClear, KeepSet: true,
	}, lookup)
	if !rep.OK {
		t.Fatalf("open %s: %s %s", point, rep.Code, rep.Error)
	}
	return rep
}

func sensitiveViewer() *fakeViewer {
	return &fakeViewer{view: View{
		MTI: "0200", Flow: FlowRequest, PairsWith: "0210", Key: "000001|T1",
		Fields: []Field{{ID: 2, Value: "411111******1111", Masked: true}},
	}}
}

// A tap opened without a keep publishes only the live records, as before.
func TestATapWithoutKeepKeepsNothing(t *testing.T) {
	r, s, _ := newTestRack(testConfig())
	lookup := lookupOf(map[string]Viewer{"enc": sensitiveViewer()})
	openKeep(t, r, lookup, "enc.out", false, 0, false)
	r.Observe("enc", "out", Out, msg())

	if got := s.bySubject(KeepSubject("rack-a", "enc", "out")); len(got) != 0 {
		t.Fatalf("%d records to keep, want none", len(got))
	}
	if got := s.bySubject(Subject("rack-a", "enc", "out")); len(got) != 1 {
		t.Fatalf("%d live records, want 1", len(got))
	}
}

// A masked tap with a keep sends the same record to keep, with its keep.
func TestAKeptTapSendsACopyToKeep(t *testing.T) {
	r, s, _ := newTestRack(testConfig())
	lookup := lookupOf(map[string]Viewer{"enc": sensitiveViewer()})
	rep := openKeep(t, r, lookup, "enc.out", false, time.Hour, false)
	if rep.Taps[0].KeepMillis != time.Hour.Milliseconds() {
		t.Fatalf("the open reports keep %d, want an hour", rep.Taps[0].KeepMillis)
	}
	m := msg()
	r.Observe("enc", "out", Out, m)

	kept := s.bySubject(KeepSubject("rack-a", "enc", "out"))
	if len(kept) != 1 {
		t.Fatalf("%d records to keep, want 1", len(kept))
	}
	if kept[0].MsgID != m.FluxID.String() || kept[0].KeepMillis != time.Hour.Milliseconds() || !kept[0].Fields[0].Masked {
		t.Fatalf("kept record %+v; want the message, masked, with a keep of an hour", kept[0])
	}
	if live := s.bySubject(Subject("rack-a", "enc", "out")); live[0].KeepMillis != 0 {
		t.Fatalf("the live record carries a keep: %+v", live[0])
	}
}

// A clear tap is kept masked unless the Mixer stores clear values. The pair of
// a reply is found once and is the same in both copies.
func TestAClearTapIsKeptMasked(t *testing.T) {
	cfg := testConfig()
	cfg.AllowClear = true
	r, s, c := newTestRack(cfg)
	req := sensitiveViewer()
	rep := &fakeViewer{view: View{
		MTI: "0210", Flow: FlowResponse, PairsWith: "0200", Key: "000001|T1",
		Fields: []Field{{ID: 2, Value: "411111******1111", Masked: true}},
	}}
	lookup := lookupOf(map[string]Viewer{"enc": req, "dec": rep})
	openKeep(t, r, lookup, "enc.out", true, time.Hour, false)
	openKeep(t, r, lookup, "dec.out", true, time.Hour, false)

	request := msg()
	r.Observe("enc", "out", Out, request)
	if r.waiting != 1 {
		t.Fatalf("%d requests waiting, want 1: the masked copy must not be remembered again", r.waiting)
	}
	c.advance(12 * time.Millisecond)
	r.Observe("dec", "out", Out, msg())

	live := s.bySubject(Subject("rack-a", "dec", "out"))[0]
	kept := s.bySubject(KeepSubject("rack-a", "dec", "out"))[0]
	if live.Fields[0].Masked || !live.Clear {
		t.Fatalf("live record %+v, want clear", live)
	}
	if !kept.Fields[0].Masked || kept.Clear {
		t.Fatalf("kept record %+v, want masked", kept)
	}
	if kept.RequestID != request.FluxID.String() || kept.RoundTripMicros != 12000 || kept.RequestID != live.RequestID {
		t.Fatalf("kept pair %q %d, live pair %q %d; want the request and 12000 in both",
			kept.RequestID, kept.RoundTripMicros, live.RequestID, live.RoundTripMicros)
	}
}

// When the Mixer stores clear values, a clear tap is kept clear.
func TestAClearTapIsKeptClearWhenTheMixerAllowsIt(t *testing.T) {
	cfg := testConfig()
	cfg.AllowClear = true
	r, s, _ := newTestRack(cfg)
	lookup := lookupOf(map[string]Viewer{"enc": sensitiveViewer()})
	openKeep(t, r, lookup, "enc.out", true, time.Hour, true)
	r.Observe("enc", "out", Out, msg())

	kept := s.bySubject(KeepSubject("rack-a", "enc", "out"))[0]
	if kept.Fields[0].Masked || !kept.Clear {
		t.Fatalf("kept record %+v, want clear", kept)
	}
}

// A renewal that changes the keep is recorded as an opening; one that keeps it
// is a renewal. The list reports the keep.
func TestAChangeOfKeepIsAnOpening(t *testing.T) {
	r, _, _ := newTestRack(testConfig())
	lookup := lookupOf(map[string]Viewer{"enc": sensitiveViewer()})
	openKeep(t, r, lookup, "enc.out", false, time.Hour, false)
	if rep := openKeep(t, r, lookup, "enc.out", false, time.Hour, false); !rep.Taps[0].Renewed {
		t.Fatal("the same keep again is a renewal")
	}
	if rep := openKeep(t, r, lookup, "enc.out", false, 2*time.Hour, false); rep.Taps[0].Renewed {
		t.Fatal("a new keep is an opening")
	}
	list := r.Handle(Request{Op: OpList}, lookup)
	if len(list.Taps) != 1 || list.Taps[0].KeepMillis != (2*time.Hour).Milliseconds() {
		t.Fatalf("list %+v, want the tap with a keep of two hours", list.Taps)
	}
	if rep := r.Handle(Request{Op: OpOpen, Gear: "enc", Port: "out", TTLMillis: 1000, KeepMillis: -1, KeepSet: true}, lookup); rep.OK || rep.Code != CodeBadRequest {
		t.Fatalf("a negative keep: %+v, want a bad request", rep)
	}
}

// A renewal that does not set the keep leaves it: a viewer that renews the
// tap does not stop the keep another one asked for. A keep of zero, set,
// stops it, and a tap opened again after it expired keeps nothing.
func TestARenewalWithoutAKeepLeavesIt(t *testing.T) {
	r, s, c := newTestRack(testConfig())
	lookup := lookupOf(map[string]Viewer{"enc": sensitiveViewer()})
	renew := func() Reply {
		return r.Handle(Request{Op: OpOpen, Gear: "enc", Port: "out", TTLMillis: time.Minute.Milliseconds()}, lookup)
	}
	openKeep(t, r, lookup, "enc.out", false, time.Hour, false)
	if rep := renew(); !rep.OK || !rep.Taps[0].Renewed || rep.Taps[0].KeepMillis != time.Hour.Milliseconds() {
		t.Fatalf("renewal %+v, want a plain renewal that keeps an hour", rep)
	}
	r.Observe("enc", "out", Out, msg())
	if n := len(s.bySubject(KeepSubject("rack-a", "enc", "out"))); n != 1 {
		t.Fatalf("%d kept records after the renewal, want 1", n)
	}

	if rep := openKeep(t, r, lookup, "enc.out", false, 0, false); rep.Taps[0].Renewed || rep.Taps[0].KeepMillis != 0 {
		t.Fatalf("open %+v, want the keep stopped, recorded as an opening", rep)
	}
	openKeep(t, r, lookup, "enc.out", false, time.Hour, false)
	c.advance(2 * time.Minute)
	if rep := renew(); rep.Taps[0].Renewed || rep.Taps[0].KeepMillis != 0 {
		t.Fatalf("open after expiry %+v, want a new tap with no keep", rep)
	}
}

// Every record names the scenario the Rack ran when it saw the message, the
// kept copy that the gear builds again included.
func TestRecordsNameTheScenario(t *testing.T) {
	cfg := testConfig()
	cfg.AllowClear = true
	r, s, _ := newTestRack(cfg)
	lookup := lookupOf(map[string]Viewer{"enc": sensitiveViewer()})
	openKeep(t, r, lookup, "enc.out", true, time.Hour, false)

	r.Observe("enc", "out", Out, msg())
	if got := s.bySubject(Subject("rack-a", "enc", "out"))[0].ScenarioURN; got != "" {
		t.Fatalf("scenario %q before one is set, want none", got)
	}

	r.SetScenarioURN("switch:v1.2.0")
	r.Observe("enc", "out", Out, msg())
	r.SetScenarioURN("switch:v1.3.0")
	r.Observe("enc", "out", Out, msg())

	live := s.bySubject(Subject("rack-a", "enc", "out"))
	kept := s.bySubject(KeepSubject("rack-a", "enc", "out"))
	for i, want := range []string{"switch:v1.2.0", "switch:v1.3.0"} {
		if live[i+1].ScenarioURN != want || kept[i+1].ScenarioURN != want {
			t.Errorf("message %d: live %q, kept %q; want %q in both", i+1, live[i+1].ScenarioURN, kept[i+1].ScenarioURN, want)
		}
	}
}
