// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package sdl

import (
	"slices"
	"testing"
)

// The metadata carries the correlation keys and the flow of each message, so a
// gear can pair a response with its request without reading the spec again.
func TestMetaCarriesCorrelationAndFlows(t *testing.T) {
	_, meta, err := LoadSpec(refSpec)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(meta.CorrelateOn, []string{"stan", "terminal_id"}) {
		t.Errorf("CorrelateOn = %v", meta.CorrelateOn)
	}
	for _, alias := range meta.CorrelateOn {
		if _, ok := meta.IDByAlias[alias]; !ok {
			t.Errorf("correlate_on names %q, which no field has as its alias", alias)
		}
	}
	want := map[string]MessageFlow{
		"0100": {Flow: "request", PairsWith: "0110"},
		"0110": {Flow: "response", PairsWith: "0100"},
		"0800": {Flow: "request", PairsWith: "0810"},
	}
	for code, w := range want {
		if got := meta.Flows[code]; got != w {
			t.Errorf("Flows[%s] = %+v, want %+v", code, got, w)
		}
	}
}
