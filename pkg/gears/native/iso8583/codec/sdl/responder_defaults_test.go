// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package sdl

import "testing"

// The responder's defaults are read from the spec's responder section, so a
// gear with no answer of its own can take them from the protocol.
func TestResponderDefaultsAreReadFromTheSpec(t *testing.T) {
	doc := resolveWire + "  fields:\n    39: {name: RC}\n    38: {name: Auth}\n" +
		"  x-fluxrig-simulation:\n    responder:\n      default:\n        39: \"00\"\n        38: \"$AUTH\"\n"
	spec, err := ParseSemantic([]byte(doc))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if got := spec.Simulation.ResponderDefaults[39].Raw; got != "00" {
		t.Fatalf("field 39 default = %q, want 00", got)
	}
	if got := spec.Simulation.ResponderDefaults[38].Raw; got != "$AUTH" {
		t.Fatalf("field 38 default = %q, want $AUTH", got)
	}
}
