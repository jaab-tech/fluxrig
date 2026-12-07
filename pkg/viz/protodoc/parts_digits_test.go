// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package protodoc

import (
	"strings"
	"testing"

	"github.com/jaab-tech/fluxrig/pkg/gears/native/iso8583/codec/sdl"
)

const positionalPartsSpec = `spec:
  id: parts
  name: Parts
  version: 1.0.0
  protocol: iso8583
  messages:
    catalog:
      "0200": {name: Financial Request, flow: request, pairs_with: "0210"}
      "0210": {name: Financial Response, flow: response, pairs_with: "0200"}
  enums:
    processing_txn_type:
      closed: true
      values:
        "00": {name: Goods and services}
  fields:
    3:
      name: PROCESSING CODE
      subfields:
        layout: positional
        parts:
          - {name: Transaction type, values_ref: processing_txn_type}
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
`

// Each part of a positional composite shows where it sits and how it is encoded,
// in every format the reference is written in.
func TestPositionalPartsShowTheirDigitsInEveryFormat(t *testing.T) {
	spec, err := sdl.ParseSemantic([]byte(positionalPartsSpec))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	md := Markdown(spec, Options{Scope: ScopeComplete})
	page := HTML(spec, Options{Scope: ScopeComplete})
	for _, want := range []string{"1–2 (BCD)", "3–4 (BCD)", "5–6 (BCD)"} {
		if !strings.Contains(md, want) {
			t.Errorf("markdown is missing the part position %q", want)
		}
		if !strings.Contains(page, want) {
			t.Errorf("html is missing the part position %q", want)
		}
	}
}

// A composite's length says what it measures: bytes, and the digits those hold.
func TestCompositeLengthSaysItsUnit(t *testing.T) {
	spec, err := sdl.ParseSemantic([]byte(positionalPartsSpec))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	src := Options{Scope: ScopeComplete, Source: []byte(positionalPartsSpec)}
	md := Markdown(spec, src)
	page := HTML(spec, src)
	if !strings.Contains(page, "3 bytes, digits 1–6") {
		t.Error("html does not say the length is 3 bytes and digits 1–6")
	}
	if !strings.Contains(md, "3 bytes, digits 1–6") {
		t.Error("markdown does not say the length is 3 bytes and digits 1–6")
	}
}
