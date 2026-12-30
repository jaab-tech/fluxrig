// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package tap

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
)

// plainMsg is a message of a gear that knows no spec: headers, metadata, a
// payload and a raw frame.
func plainMsg() *fluxmsg.FluxMsg {
	m := msg()
	m.RefFluxID = uuid.New()
	m.SrcGearID = uuid.New()
	m.TraceID = "trace-1"
	m.Flags = 3
	m.TSInit = time.Date(2026, 12, 15, 11, 59, 0, 0, time.UTC).UnixNano()
	m.Metadata = map[string]string{"conn.id": "c-7"}
	m.Data = map[string]any{"pan": "4111111111111111"}
	m.RawPayload = []byte{0xca, 0xfe}
	m.Path = []*fluxmsg.Hop{{GearID: uuid.New(), PortID: uuid.New(), TSNano: m.TSInit}}
	return m
}

// A port of a gear that knows no spec gives the identity, the path and the
// metadata of each message, and withholds the payload of a masked tap.
func TestAPortWithoutSpecWithholdsThePayload(t *testing.T) {
	r, s, _ := newTestRack(testConfig())
	lookup := lookupOf(map[string]Viewer{"router": nil})
	if rep := open1(t, r, lookup, "router.out", time.Minute, false); !rep.OK {
		t.Fatalf("open: %+v", rep)
	}
	m := plainMsg()
	r.Observe("router", "out", Out, m)

	rec := s.all()[0]
	if rec.Port != "out" || rec.RefID != m.RefFluxID.String() || rec.SrcGear != m.SrcGearID.String() ||
		rec.TraceID != "trace-1" || rec.Flags != 3 || !rec.Made.Equal(time.Unix(0, m.TSInit).UTC()) {
		t.Fatalf("identity: %+v", rec)
	}
	if len(rec.Path) != 1 || rec.Path[0].GearID != m.Path[0].GearID.String() || rec.Path[0].PortID == "" {
		t.Fatalf("path: %+v", rec.Path)
	}
	if rec.Metadata["conn.id"] != "c-7" {
		t.Fatalf("metadata: %+v", rec.Metadata)
	}
	if rec.Data != nil || rec.RawHex != "" || !rec.PayloadWithheld || rec.Clear {
		t.Fatalf("a masked record carries the payload: data=%s raw=%q withheld=%v", rec.Data, rec.RawHex, rec.PayloadWithheld)
	}
	if rec.MTI != "" || len(rec.Fields) != 0 {
		t.Fatalf("a record without a spec has fields: %+v", rec)
	}
}

// A clear tap on a port without a spec gives the payload and the raw frame.
func TestAClearPortWithoutSpecGivesThePayload(t *testing.T) {
	cfg := testConfig()
	cfg.AllowClear = true
	r, s, _ := newTestRack(cfg)
	lookup := lookupOf(map[string]Viewer{"router": nil})
	open1(t, r, lookup, "router.in", time.Minute, true)
	r.Observe("router", "in", In, plainMsg())

	rec := s.all()[0]
	var data map[string]any
	if err := json.Unmarshal(rec.Data, &data); err != nil || data["pan"] != "4111111111111111" {
		t.Fatalf("data %s: %v", rec.Data, err)
	}
	if rec.RawHex != "cafe" || rec.PayloadWithheld || !rec.Clear {
		t.Fatalf("record: %+v", rec)
	}
}

// A message with no payload withholds nothing.
func TestAMessageWithoutPayloadWithholdsNothing(t *testing.T) {
	r, s, _ := newTestRack(testConfig())
	lookup := lookupOf(map[string]Viewer{"router": nil})
	open1(t, r, lookup, "router.out", time.Minute, false)
	r.Observe("router", "out", Out, msg())
	if rec := s.all()[0]; rec.PayloadWithheld {
		t.Fatalf("record: %+v", rec)
	}
}

// A gear with a spec also carries the identity of the message.
func TestARecordWithASpecCarriesTheIdentity(t *testing.T) {
	r, s, _ := newTestRack(testConfig())
	lookup := lookupOf(map[string]Viewer{"codec": &fakeViewer{view: View{MTI: "0100"}}})
	open1(t, r, lookup, "codec.out", time.Minute, false)
	m := plainMsg()
	r.Observe("codec", "out", Out, m)
	rec := s.all()[0]
	if rec.TraceID != "trace-1" || len(rec.Path) != 1 || rec.MTI != "0100" {
		t.Fatalf("record: %+v", rec)
	}
	if rec.Metadata != nil || rec.Data != nil {
		t.Fatalf("a record with a spec carries the generic fields: %+v", rec)
	}
}

// A payload over the size cap is dropped, and the record says it was withheld.
func TestAnOversizedPayloadIsWithheld(t *testing.T) {
	cfg := testConfig()
	cfg.AllowClear = true
	cfg.MaxRecordBytes = 900
	r, s, _ := newTestRack(cfg)
	lookup := lookupOf(map[string]Viewer{"router": nil})
	open1(t, r, lookup, "router.out", time.Minute, true)
	m := plainMsg()
	m.Data = map[string]any{"blob": strings.Repeat("x", 2000)}
	r.Observe("router", "out", Out, m)

	rec := s.all()[0]
	if !rec.Truncated || rec.Data != nil || !rec.PayloadWithheld {
		t.Fatalf("record not cut to the cap: truncated=%v data=%d withheld=%v", rec.Truncated, len(rec.Data), rec.PayloadWithheld)
	}
	if rec.MsgID != m.FluxID.String() || rec.Port != "out" {
		t.Fatalf("the cut lost the identity: %+v", rec)
	}
}
