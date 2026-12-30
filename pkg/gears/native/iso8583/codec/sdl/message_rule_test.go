// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package sdl

import "testing"

// A message rule that omits usage means optional. The loader fills it in, so
// the validator and the reference read the same value and neither shows a gap.
func TestMessageRuleWithoutUsageIsOptional(t *testing.T) {
	doc := resolveWire + "  fields:\n    39: {name: RC, messages: [{mti: \"0210\", response_value: echo}]}\n"
	spec, err := ParseSemantic([]byte(doc))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	rules := spec.Fields[39].Messages
	if len(rules) != 1 {
		t.Fatalf("want 1 rule, got %d", len(rules))
	}
	if rules[0].Usage != "optional" {
		t.Fatalf("usage = %q, want optional", rules[0].Usage)
	}
	if rules[0].ResponseValue != "echo" {
		t.Fatalf("response_value was lost: %q", rules[0].ResponseValue)
	}
}

// An explicit usage is kept as written, whatever the default is.
func TestMessageRuleExplicitUsageIsKept(t *testing.T) {
	doc := resolveWire + "  fields:\n    39: {name: RC, messages: [{mti: \"0210\", usage: mandatory}]}\n"
	spec, err := ParseSemantic([]byte(doc))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if got := spec.Fields[39].Messages[0].Usage; got != "mandatory" {
		t.Fatalf("usage = %q, want mandatory", got)
	}
}
