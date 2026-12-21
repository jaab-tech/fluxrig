// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package tap

import (
	"strings"
	"testing"
	"time"
)

// A tap the scenario declares keeps records with nobody watching, publishes
// no live record, and does not expire.
func TestAScenarioTapKeepsWithoutAViewer(t *testing.T) {
	r, s, c := newTestRack(testConfig())
	lookup := lookupOf(map[string]Viewer{"enc": sensitiveViewer()})
	if p := r.SetScenario(map[Point]ScenarioTap{{"enc", "out"}: {Keep: time.Hour}}, lookup); len(p) != 0 {
		t.Fatalf("problems %v", p)
	}
	c.advance(24 * time.Hour)
	r.Observe("enc", "out", Out, msg())

	if n := len(s.bySubject(Subject("rack-a", "enc", "out"))); n != 0 {
		t.Fatalf("%d live records with nobody watching, want none", n)
	}
	kept := s.bySubject(KeepSubject("rack-a", "enc", "out"))
	if len(kept) != 1 || kept[0].KeepMillis != time.Hour.Milliseconds() || !kept[0].Fields[0].Masked || kept[0].Clear {
		t.Fatalf("kept %+v, want one masked record kept an hour", kept)
	}
	list := r.Handle(Request{Op: OpList}, lookup)
	if len(list.Taps) != 1 || list.Taps[0].ScenarioKeepMillis != time.Hour.Milliseconds() || !list.Taps[0].Expires.IsZero() {
		t.Fatalf("list %+v, want the scenario tap with no expiry", list.Taps)
	}
}

// A viewer joins a scenario tap: it sees live records, cannot lower the
// keep, and its close or its expiry ends only its own part.
func TestAViewerJoinsAScenarioTap(t *testing.T) {
	cfg := testConfig()
	cfg.AllowClear = true
	r, s, c := newTestRack(cfg)
	lookup := lookupOf(map[string]Viewer{"enc": sensitiveViewer()})
	r.SetScenario(map[Point]ScenarioTap{{"enc", "out"}: {Keep: 2 * time.Hour}}, lookup)

	rep := r.Handle(Request{Op: OpOpen, Gear: "enc", Port: "out", TTLMillis: time.Minute.Milliseconds(), Clear: true, ClearSet: true,
		KeepMillis: time.Hour.Milliseconds(), KeepSet: true}, lookup)
	if !rep.OK || rep.Taps[0].ScenarioKeepMillis != (2*time.Hour).Milliseconds() || rep.Taps[0].KeepMillis != time.Hour.Milliseconds() {
		t.Fatalf("open %+v, want the viewer's keep beside the scenario's", rep)
	}
	r.Observe("enc", "out", Out, msg())
	live := s.bySubject(Subject("rack-a", "enc", "out"))
	kept := s.bySubject(KeepSubject("rack-a", "enc", "out"))
	if len(live) != 1 || !live[0].Clear || live[0].Fields[0].Masked {
		t.Fatalf("live %+v, want one clear record for the viewer", live)
	}
	if len(kept) != 1 || kept[0].KeepMillis != (2*time.Hour).Milliseconds() || !kept[0].Fields[0].Masked {
		t.Fatalf("kept %+v, want one masked record kept the longer keep", kept)
	}

	if rep := r.Handle(Request{Op: OpClose, Gear: "enc", Port: "out"}, lookup); !rep.OK {
		t.Fatalf("close %+v", rep)
	}
	r.Observe("enc", "out", Out, msg())
	if n := len(s.bySubject(Subject("rack-a", "enc", "out"))); n != 1 {
		t.Fatalf("%d live records after the viewer closed, want still 1", n)
	}
	if n := len(s.bySubject(KeepSubject("rack-a", "enc", "out"))); n != 2 {
		t.Fatalf("%d kept records after the viewer closed, want 2: the scenario tap stays", n)
	}

	r.Handle(Request{Op: OpOpen, Gear: "enc", Port: "out", TTLMillis: time.Minute.Milliseconds()}, lookup)
	c.advance(2 * time.Minute)
	list := r.Handle(Request{Op: OpList}, lookup)
	if len(list.Taps) != 1 || !list.Taps[0].Expires.IsZero() {
		t.Fatalf("list %+v, want the scenario tap, its viewer expired", list.Taps)
	}
}

// A scenario that no longer declares the tap closes it, unless a viewer
// still has it open.
func TestAScenarioWithoutTheTapClosesIt(t *testing.T) {
	r, _, _ := newTestRack(testConfig())
	lookup := lookupOf(map[string]Viewer{"enc": sensitiveViewer(), "dec": sensitiveViewer()})
	r.SetScenario(map[Point]ScenarioTap{{"enc", "out"}: {Keep: time.Hour}, {"dec", "out"}: {Keep: time.Hour}}, lookup)
	open1(t, r, lookup, "dec.out", time.Minute, false)

	r.SetScenario(nil, lookup)
	if r.Active("enc", "out") {
		t.Fatal("the tap the scenario dropped is still open")
	}
	list := r.Handle(Request{Op: OpList}, lookup)
	if len(list.Taps) != 1 || list.Taps[0].Gear != "dec" || list.Taps[0].ScenarioKeepMillis != 0 {
		t.Fatalf("list %+v, want dec, held by its viewer only", list.Taps)
	}
}

// A scenario tap that cannot open as declared is reported: a gear that does
// not run here or a port it does not have, and a clear keep on a Rack that
// does not allow clear taps, which is kept masked.
func TestScenarioTapProblems(t *testing.T) {
	r, s, _ := newTestRack(testConfig())
	lookup := lookupOf(map[string]Viewer{"enc": sensitiveViewer(), "router": nil})
	problems := r.SetScenario(map[Point]ScenarioTap{
		{"enc", "out"}: {Keep: time.Hour, Clear: true}, {"router", "nope"}: {Keep: time.Hour}, {"gone", "out"}: {Keep: time.Hour},
	}, lookup)
	if len(problems) != 3 {
		t.Fatalf("problems %v, want 3", problems)
	}
	if !strings.Contains(strings.Join(problems, "\n"), "allow_clear") {
		t.Fatalf("problems %v, want the clear keep reported", problems)
	}
	r.Observe("enc", "out", Out, msg())
	if kept := s.bySubject(KeepSubject("rack-a", "enc", "out")); len(kept) != 1 || kept[0].Clear || !kept[0].Fields[0].Masked {
		t.Fatalf("kept %+v, want masked", kept)
	}
	var none *Rack
	if p := none.SetScenario(map[Point]ScenarioTap{{"enc", "out"}: {Keep: time.Hour}}, lookup); len(p) != 1 {
		t.Fatalf("a Rack without tap settings: %v, want one problem", p)
	}
}

// A scenario that keeps clear values on a Rack that allows them keeps the
// records clear, and a masked viewer still sees them masked.
func TestAClearScenarioTapKeepsClear(t *testing.T) {
	cfg := testConfig()
	cfg.AllowClear = true
	r, s, _ := newTestRack(cfg)
	lookup := lookupOf(map[string]Viewer{"enc": sensitiveViewer()})
	r.SetScenario(map[Point]ScenarioTap{{"enc", "out"}: {Keep: time.Hour, Clear: true}}, lookup)
	open1(t, r, lookup, "enc.out", time.Minute, false)
	r.Observe("enc", "out", Out, msg())

	live := s.bySubject(Subject("rack-a", "enc", "out"))
	kept := s.bySubject(KeepSubject("rack-a", "enc", "out"))
	if len(live) != 1 || live[0].Clear || !live[0].Fields[0].Masked {
		t.Fatalf("live %+v, want masked for the viewer", live)
	}
	if len(kept) != 1 || !kept[0].Clear || kept[0].Fields[0].Masked {
		t.Fatalf("kept %+v, want clear", kept)
	}
	if kept[0].MsgID != live[0].MsgID {
		t.Fatal("the two copies are of different messages")
	}
}
