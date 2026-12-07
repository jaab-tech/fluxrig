// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package protodoc

import (
	"strings"
	"testing"

	"github.com/jaab-tech/fluxrig/pkg/gears/native/iso8583/codec/sdl"
)

// A value list is folded by default: a closed details whose summary counts the
// values, so the reader sees the shape of the reference before the long lists.
func TestValueListsAreFoldedByDefault(t *testing.T) {
	spec, err := sdl.ParseSemantic([]byte(positionalPartsSpec))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	page := HTML(spec, Options{Scope: ScopeComplete})
	if !strings.Contains(page, `<details class="vals">`) {
		t.Fatal("value lists are not in a details element")
	}
	if strings.Contains(page, `<details class="vals" open`) {
		t.Fatal("a value list is open by default")
	}
	if !strings.Contains(page, "1 value") {
		t.Error("the folded list does not say how many values it holds")
	}
}
