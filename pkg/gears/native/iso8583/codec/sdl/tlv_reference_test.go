// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package sdl

import (
	"bytes"
	"encoding/hex"
	"testing"

	"github.com/moov-io/iso8583"
	"github.com/moov-io/iso8583/field"
)

// The reference spec reads DE 55 as EMV writes it: each tag, its BER length and
// its bytes. A tag the spec does not declare (9F27 here) is kept and written
// back, and the field comes back byte for byte.
func TestReferenceICCDataIsBERTLV(t *testing.T) {
	spec, _, err := LoadSpec("../../../../../../examples/specs/iso8583-v87-ascii.yaml")
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	icc, err := hex.DecodeString("9f0206000000001000" + "5f2a020840" + "9f270180" + "9f36020001")
	if err != nil {
		t.Fatal(err)
	}

	m := iso8583.NewMessage(spec)
	m.MTI("0200")
	if err = m.BinaryField(55, icc); err != nil {
		t.Fatalf("set DE 55: %v", err)
	}
	frame, err := m.Pack()
	if err != nil {
		t.Fatalf("pack: %v", err)
	}

	back := iso8583.NewMessage(spec)
	if err = back.Unpack(frame); err != nil {
		t.Fatalf("unpack: %v", err)
	}
	c, ok := back.GetField(55).(*field.Composite)
	if !ok {
		t.Fatalf("DE 55 is %T, want a composite", back.GetField(55))
	}
	subs := c.GetSubfields()
	for tag, want := range map[string]string{"9F02": "000000001000", "5F2A": "0840", "9F36": "0001"} {
		sub, found := subs[tag]
		if !found {
			t.Errorf("tag %s is missing", tag)
			continue
		}
		got, readErr := sub.String()
		if readErr != nil || got != want {
			t.Errorf("tag %s = %q (%v), want %q", tag, got, readErr, want)
		}
	}
	again, err := c.Bytes()
	if err != nil {
		t.Fatalf("repack DE 55: %v", err)
	}
	if !bytes.Contains(again, []byte{0x9f, 0x27, 0x01, 0x80}) {
		t.Errorf("the undeclared tag 9F27 did not survive: %x", again)
	}
	if len(again) != len(icc) {
		t.Errorf("DE 55 comes back as %x, want the %d bytes it came in", again, len(icc))
	}
}
