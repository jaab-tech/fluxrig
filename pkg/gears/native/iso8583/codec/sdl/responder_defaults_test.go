// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package sdl

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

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

// The responder's rules are read from the spec too, in order, so the cases a
// scheme answers differently are a property of the protocol like its defaults.
func TestResponderRulesAreReadFromTheSpec(t *testing.T) {
	doc := resolveWire + "  fields:\n    4: {name: Amount}\n    39: {name: RC}\n" +
		"  x-fluxrig-simulation:\n    responder:\n      default:\n        39: \"00\"\n      rules:\n" +
		"        - name: \"Over limit\"\n          when: \"field(4) > 1000000\"\n          set:\n            39: \"51\"\n          delay: 20ms\n" +
		"        - name: \"Small\"\n          when: \"field(4) < 100\"\n          set:\n            39: \"13\"\n"
	spec, err := ParseSemantic([]byte(doc))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	rules := spec.Simulation.ResponderRules
	if len(rules) != 2 {
		t.Fatalf("read %d rules, want 2", len(rules))
	}
	if rules[0].Name != "Over limit" || rules[0].When != "field(4) > 1000000" || rules[0].Delay != "20ms" {
		t.Errorf("first rule = %+v", rules[0])
	}
	if got := rules[0].SetText()["39"]; got != "51" {
		t.Errorf("first rule sets field 39 to %q, want 51", got)
	}
	if rules[1].Name != "Small" {
		t.Errorf("the rules lost their order: second is %q", rules[1].Name)
	}
}

// A rule that the responder cannot apply fails the load, as a default does.
func TestAResponderRuleThatCannotApplyIsRejected(t *testing.T) {
	cases := map[string]struct{ rule, want string }{
		"its condition reads an undeclared field": {
			rule: "        - name: \"x\"\n          when: \"field(14) < 2501\"\n          set:\n            39: \"54\"\n",
			want: "reads field 14, which this spec does not declare",
		},
		"its condition does not parse": {
			rule: "        - name: \"x\"\n          when: \"field(4) >\"\n          set:\n            39: \"51\"\n",
			want: "does not parse",
		},
		"it sets an undeclared field": {
			rule: "        - name: \"x\"\n          when: \"field(4) > 1\"\n          set:\n            38: \"ABC123\"\n",
			want: "sets field 38, which this spec does not declare",
		},
		"it draws from a set": {
			rule: "        - name: \"x\"\n          when: \"field(4) > 1\"\n          set:\n            39:\n              choose: {from: response_code}\n",
			want: "draws field 39 from a set",
		},
		"it draws from a list of values": {
			rule: "        - name: \"x\"\n          when: \"field(4) > 1\"\n          set:\n            39: {choose: [{value: \"51\"}, {value: \"61\"}]}\n",
			want: "draws field 39 from a set",
		},
		"it has no set": {
			rule: "        - name: \"x\"\n          when: \"field(4) > 1\"\n",
			want: "needs a name, a when and a set",
		},
		"its delay is not a duration": {
			rule: "        - name: \"x\"\n          when: \"field(4) > 1\"\n          set:\n            39: \"51\"\n          delay: soon\n",
			want: `has the delay "soon"`,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			body := resolveWire + "  fields:\n    4: {name: Amount}\n    39: {name: RC}\n" +
				"  x-fluxrig-simulation:\n    responder:\n      default:\n        39: \"00\"\n      rules:\n" + tc.rule
			p := filepath.Join(t.TempDir(), "spec.yaml")
			if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
				t.Fatal(err)
			}
			_, _, err := LoadSpec(p)
			if err == nil {
				t.Fatal("the spec loaded clean")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("want substring: %s\n  got: %v", tc.want, err)
			}
		})
	}
}
