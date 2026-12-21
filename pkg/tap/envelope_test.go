// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package tap

import (
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/fxamacker/cbor/v2"
	"github.com/google/uuid"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
)

// A clear record carries the whole fluxMSG: in diagnostic notation, and its
// CBOR bytes, which decode to the message the gear emitted.
func TestAClearRecordCarriesTheWholeEnvelope(t *testing.T) {
	cfg := testConfig()
	cfg.AllowClear = true
	r, s, _ := newTestRack(cfg)
	lookup := lookupOf(map[string]Viewer{"router": nil})
	if rep := open1(t, r, lookup, "router.out", time.Minute, true); !rep.OK {
		t.Fatalf("open: %+v", rep)
	}
	m := plainMsg()
	r.Observe("router", "out", Out, m)

	rec := s.all()[0]
	if rec.EnvelopeMasked {
		t.Fatalf("a clear envelope says it is masked")
	}
	for _, key := range []string{`"id"`, `"ref_id"`, `"trace": "trace-1"`, `"src_id"`, `"meta"`, `"conn.id": "c-7"`, `"data"`, `"pan": "4111111111111111"`, `"flags": 3`, `"raw": h'cafe'`, `"path"`, `"ts"`} {
		if !strings.Contains(rec.Envelope, key) {
			t.Errorf("the envelope lacks %s: %s", key, rec.Envelope)
		}
	}
	data, err := hex.DecodeString(rec.EnvelopeHex)
	if err != nil {
		t.Fatalf("envelope_hex: %v", err)
	}
	var got fluxmsg.FluxMsg
	if err := cbor.Unmarshal(data, &got); err != nil {
		t.Fatalf("the CBOR bytes do not decode: %v", err)
	}
	if got.FluxID != m.FluxID || got.TraceID != m.TraceID || got.Data["pan"] != "4111111111111111" || len(got.Path) != 1 {
		t.Fatalf("the CBOR bytes are another message: %+v", got)
	}
}

// A masked record carries the envelope without its data and raw payload, and
// without the CBOR bytes, which hold them.
func TestAMaskedRecordLeavesTheDataOutOfTheEnvelope(t *testing.T) {
	r, s, _ := newTestRack(testConfig())
	lookup := lookupOf(map[string]Viewer{"router": nil})
	open1(t, r, lookup, "router.out", time.Minute, false)
	r.Observe("router", "out", Out, plainMsg())

	rec := s.all()[0]
	if !rec.EnvelopeMasked || rec.EnvelopeHex != "" {
		t.Fatalf("masked envelope: masked=%v hex=%d", rec.EnvelopeMasked, len(rec.EnvelopeHex))
	}
	if strings.Contains(rec.Envelope, "4111111111111111") || strings.Contains(rec.Envelope, "cafe") {
		t.Fatalf("a masked envelope carries the payload: %s", rec.Envelope)
	}
	if !strings.Contains(rec.Envelope, `"trace": "trace-1"`) || !strings.Contains(rec.Envelope, `"conn.id": "c-7"`) {
		t.Fatalf("a masked envelope lost the identity or the metadata: %s", rec.Envelope)
	}
}

// A record too big for the cap loses the CBOR bytes of its envelope first.
func TestTheCapDropsTheEnvelopeBytesFirst(t *testing.T) {
	cfg := testConfig()
	cfg.AllowClear = true
	cfg.MaxRecordBytes = 1 << 16
	r, s, _ := newTestRack(cfg)
	lookup := lookupOf(map[string]Viewer{"router": nil})
	open1(t, r, lookup, "router.out", time.Minute, true)
	m := plainMsg()
	m.Data = map[string]any{"note": strings.Repeat("n", 400)}
	r.Observe("router", "out", Out, m)
	full := s.all()[0]

	cfg.MaxRecordBytes = len(full.EnvelopeHex) + len(full.Envelope) + 600
	r, s, _ = newTestRack(cfg)
	open1(t, r, lookup, "router.out", time.Minute, true)
	r.Observe("router", "out", Out, m)
	rec := s.all()[0]
	if !rec.Truncated || rec.EnvelopeHex != "" {
		t.Fatalf("the CBOR bytes were kept over the cap: truncated=%v hex=%d", rec.Truncated, len(rec.EnvelopeHex))
	}
	if rec.Envelope == "" || rec.RawHex == "" || rec.Data == nil {
		t.Fatalf("the cap dropped more than the CBOR bytes: %+v", rec)
	}
}

// The hops of the path on the tapping Rack carry the names of their gear and
// port. A hop on another Rack keeps its ids only.
func TestHopsOnThisRackAreNamed(t *testing.T) {
	r, s, _ := newTestRack(testConfig())
	gearID, portID := uuid.New(), uuid.New()
	r.SetNames(func(g, p uuid.UUID) (string, string) {
		if g != gearID {
			return "", ""
		}
		if p == portID {
			return "decode", "out"
		}
		return "decode", ""
	})
	lookup := lookupOf(map[string]Viewer{"router": nil})
	open1(t, r, lookup, "router.in", time.Minute, false)
	m := msg()
	m.Path = []*fluxmsg.Hop{
		{GearID: uuid.New(), PortID: uuid.New(), TSNano: 1},
		{GearID: gearID, PortID: portID, TSNano: 2},
	}
	r.Observe("router", "in", In, m)

	path := s.all()[0].Path
	if len(path) != 2 || path[0].Gear != "" || path[1].Gear != "decode" || path[1].Port != "out" {
		t.Fatalf("path: %+v", path)
	}
}
