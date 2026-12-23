// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package sdl

import (
	"encoding/hex"
	"strings"
	"testing"

	"github.com/moov-io/iso8583"
	"github.com/moov-io/iso8583/encoding"
)

// The reference spec gives DE 3 and DE 54 of its base positional parts. Both
// keep their base encoding, so Moov packs them as compiled, with nothing patched
// in afterwards.
func TestPositionalPartsKeepTheReferenceEncoding(t *testing.T) {
	spec, _, err := LoadSpec("../../../../../../examples/specs/iso8583-v87-ascii.yaml")
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	for _, id := range []int{3, 54} {
		if got := spec.Fields[id].Spec().Enc; got != encoding.ASCII {
			t.Errorf("DE %d compiles with encoding %T, want ASCII", id, got)
		}
	}

	m := iso8583.NewMessage(spec)
	m.MTI("0200")
	if err = m.Field(3, "0"); err != nil {
		t.Fatalf("set DE 3: %v", err)
	}
	if err = m.Field(54, "0040840C000000001000"); err != nil {
		t.Fatalf("set DE 54: %v", err)
	}
	frame, err := m.Pack()
	if err != nil {
		t.Fatalf("pack with the spec as compiled: %v", err)
	}
	if !strings.Contains(string(frame), "000000"+"020"+"0040840C000000001000") {
		t.Errorf("frame %q does not carry DE 3 padded to 000000 and DE 54 with its LLL length", frame)
	}
}

// A BCD field with positional parts stays BCD. Before, it compiled with no
// encoding, and whatever filled the gap with ASCII read three bytes of a
// processing code as six characters of text.
func TestPositionalPartsKeepABCDEncoding(t *testing.T) {
	doc := []byte(`
spec:
  id: t
  version: 1.0.0
  wire:
    format: moov
  messages:
    catalog:
      "0200": {name: Request, flow: request, pairs_with: "0210"}
      "0210": {name: Response, flow: response, pairs_with: "0200"}
  fields:
    0:
      name: MTI
      wire: {type: String, length: 4, enc: BCD, prefix: BCD.Fixed}
    1:
      name: Bitmap
      wire: {type: Bitmap, length: 8, enc: Binary, prefix: Binary.Fixed}
    3:
      name: Processing code
      subfields:
        layout: positional
        parts:
          - {name: Transaction type}
          - {name: Account from}
          - {name: Account to}
      wire:
        type: Numeric
        length: 6
        enc: BCD
        prefix: BCD.Fixed
        padding: {type: Left, pad: "0"}
        subfields:
          layout: positional
          parts:
            - {from: 1, to: 2}
            - {from: 3, to: 4}
            - {from: 5, to: 6}
`)
	spec, _, err := LoadSpecContent(doc, "")
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if got := spec.Fields[3].Spec().Enc; got != encoding.BCD {
		t.Fatalf("DE 3 compiles with encoding %T, want BCD", got)
	}

	frame, err := hex.DecodeString("0200" + "2000000000000000" + "011020")
	if err != nil {
		t.Fatal(err)
	}
	m := iso8583.NewMessage(spec)
	if err = m.Unpack(frame); err != nil {
		t.Fatalf("unpack: %v", err)
	}
	got, err := m.GetString(3)
	if err != nil || got != "11020" && got != "011020" {
		t.Fatalf("DE 3 reads %q (%v), want the digits 011020", got, err)
	}
	again, err := m.Pack()
	if err != nil {
		t.Fatalf("pack: %v", err)
	}
	if hex.EncodeToString(again) != hex.EncodeToString(frame) {
		t.Errorf("repacked %x, want %x", again, frame)
	}
}

// A repeating group cannot be a Moov composite, which reads its parts once.
func TestARepeatingCompositeIsRefused(t *testing.T) {
	doc := []byte(`
spec:
  id: t
  version: 1.0.0
  wire:
    format: moov
  messages:
    catalog:
      "0200": {name: Request, flow: request, pairs_with: "0210"}
      "0210": {name: Response, flow: response, pairs_with: "0200"}
  fields:
    0:
      name: MTI
      wire: {type: String, length: 4, enc: ASCII, prefix: ASCII.Fixed}
    1:
      name: Bitmap
      wire: {type: Bitmap, length: 8, enc: Binary, prefix: Binary.Fixed}
    54:
      name: Amounts
      wire:
        type: Composite
        length: 40
        prefix: ASCII.LLL
        subfields:
          layout: positional
          repeat: {length: 20, max: 2}
          parts:
            - {from: 1, to: 8, enc: ASCII, prefix: ASCII.Fixed}
            - {from: 9, to: 20, enc: ASCII, prefix: ASCII.Fixed}
`)
	_, _, err := LoadSpecContent(doc, "")
	if err == nil || !strings.Contains(err.Error(), "repeating") {
		t.Fatalf("load = %v, want a refusal of the repeating composite", err)
	}
}
