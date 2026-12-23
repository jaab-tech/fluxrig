// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package protodoc

import (
	"strings"
	"testing"

	"github.com/jaab-tech/fluxrig/pkg/gears/native/iso8583/codec/sdl"
)

const elementDefaultsSpec = `spec:
  id: defaults
  name: Defaults
  version: 1.0.0
  protocol: iso8583
  messages:
    catalog:
      "0200": {name: Financial Request, flow: request, pairs_with: "0210"}
      "0210": {name: Financial Response, flow: response, pairs_with: "0200"}
  enums:
    response_code:
      closed: false
      values:
        "00": {name: Approved}
  fields:
    2:
      name: PAN
      alias: pan
    7:
      name: TRANSMISSION DATE AND TIME
    38:
      name: AUTH
    39:
      name: RESPONSE CODE
      values_ref: response_code
  x-fluxrig-simulation:
    defaults:
      7: "$NOW"
    "0200":
      2: "$PAN(4111, 16)"
    responder:
      default:
        39: "00"
        38: "$AUTH"
      rules:
        - name: "Do not honour"
          when: "present(2)"
          set:
            39: "05"
`

// An element says what the generator and the responder put in it, in every format.
func TestAnElementShowsItsDefaults(t *testing.T) {
	spec, err := sdl.ParseSemantic([]byte(elementDefaultsSpec))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	md := Markdown(spec, Options{Scope: ScopeComplete})
	page := HTML(spec, Options{Scope: ScopeComplete})
	for _, want := range []string{
		"Responder default",
		"00 (Approved)",
		"Generator default",
		"Generated for 0200 Financial Request",
		"$PAN(4111, 16)",
		"$AUTH",
		"Responder, Do not honour",
		"05 when present(2)",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("markdown is missing %q", want)
		}
		if !strings.Contains(page, want) {
			t.Errorf("html is missing %q", want)
		}
	}
}
