// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package sdl

import (
	"fmt"
	"strings"
	"testing"

	"github.com/moov-io/iso8583"
	"github.com/moov-io/iso8583/field"
)

// A positional composite in BCD: DE 3 is three subfields of two digits each, packed
// into the three bytes of its six digits. The parts read back as their own values.
func TestPositionalCompositeDecodesItsParts(t *testing.T) {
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
      name: PROCESSING CODE
      subfields:
        layout: positional
        parts:
          - {name: Transaction type}
          - {name: Account type, from}
          - {name: Account type, to}
      wire:
        type: Composite
        length: 3
        prefix: BCD.Fixed
        subfields:
          layout: positional
          parts:
            - {from: 1, to: 2, enc: BCD, prefix: BCD.Fixed}
            - {from: 3, to: 4, enc: BCD, prefix: BCD.Fixed}
            - {from: 5, to: 6, enc: BCD, prefix: BCD.Fixed}
`)
	spec, _, err := LoadSpecContent(doc, "")
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	// MTI 0200 in BCD, bitmap with bit 3 set, then DE 3 as "010000": 01 00 00 in BCD.
	msg := []byte{0x02, 0x00, 0x20, 0, 0, 0, 0, 0, 0, 0, 0x01, 0x00, 0x00}
	isoMsg := iso8583.NewMessage(spec)
	if err := isoMsg.Unpack(msg); err != nil {
		t.Fatalf("unpack: %v", err)
	}
	f, ok := isoMsg.GetField(3).(*field.Composite)
	if !ok {
		t.Fatalf("field 3 is not a composite: %T", isoMsg.GetField(3))
	}
	subs := f.GetSubfields()
	want := map[string]string{"1": "01", "2": "00", "3": "00"}
	for part, value := range want {
		sub, found := subs[part]
		if !found {
			t.Fatalf("part %s is missing", part)
		}
		got, err := sub.String()
		if err != nil || got != value {
			t.Errorf("part %s = %q (%v), want %q", part, got, err, value)
		}
	}
}

// A BCD composite's wire length is in bytes and its parts in digits: 3 bytes hold 6
// digits. A length that does not cover its parts is refused at load.
func TestCompositeLengthMustCoverItsParts(t *testing.T) {
	doc := func(length int) []byte {
		return []byte(fmt.Sprintf(`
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
      name: PROCESSING CODE
      subfields:
        layout: positional
        parts:
          - {name: Transaction type}
          - {name: Account type, from}
          - {name: Account type, to}
      wire:
        type: Composite
        length: %d
        prefix: BCD.Fixed
        subfields:
          layout: positional
          parts:
            - {from: 1, to: 2, enc: BCD, prefix: BCD.Fixed}
            - {from: 3, to: 4, enc: BCD, prefix: BCD.Fixed}
            - {from: 5, to: 6, enc: BCD, prefix: BCD.Fixed}
`, length))
	}
	if _, _, err := LoadSpecContent(doc(3), ""); err != nil {
		t.Fatalf("3 bytes hold the 6 digits of the parts, and was refused: %v", err)
	}
	_, _, err := LoadSpecContent(doc(2), "")
	if err == nil || !strings.Contains(err.Error(), "its parts end at position 6") {
		t.Fatalf("a 2-byte composite whose parts reach digit 6 was not refused: %v", err)
	}
}
