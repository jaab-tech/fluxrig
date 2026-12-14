// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package bento

import (
	"testing"

	"github.com/fxamacker/cbor/v2"
	"github.com/warpstreamlabs/bento/public/service"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
)

// A JSON number that enters a Bento pipeline must still be a number after the
// message crosses a wire. Bento parses JSON numbers as json.Number, a string
// type, and CBOR encodes a string type as a text string.
func TestFromBentoMessageKeepsNumbersAcrossTheWire(t *testing.T) {
	bm := service.NewMessage([]byte(`{"device":"pump","whole":1234,"fraction":1.5,"nested":{"n":2},"list":[3,4.25],"big":123456789012345678901}`))

	fm, err := FromBentoMessage(bm)
	if err != nil {
		t.Fatalf("FromBentoMessage: %v", err)
	}
	wire, err := cbor.Marshal(fm)
	if err != nil {
		t.Fatalf("cbor.Marshal: %v", err)
	}
	var got fluxmsg.FluxMsg
	if err := cbor.Unmarshal(wire, &got); err != nil {
		t.Fatalf("cbor.Unmarshal: %v", err)
	}
	data := normalizeMap(got.Data)

	if v, ok := data["whole"].(string); ok {
		t.Fatalf("whole crossed the wire as the string %q", v)
	}
	assertNumber(t, "whole", data["whole"], 1234)
	assertNumber(t, "fraction", data["fraction"], 1.5)
	assertNumber(t, "nested.n", data["nested"].(map[string]any)["n"], 2)
	list := data["list"].([]any)
	assertNumber(t, "list[0]", list[0], 3)
	assertNumber(t, "list[1]", list[1], 4.25)
	// Too large for an int64: kept as written rather than rounded by a float64.
	if data["big"] != "123456789012345678901" {
		t.Fatalf("big = %#v, want the string 123456789012345678901", data["big"])
	}
	if data["device"] != "pump" {
		t.Fatalf("device = %#v, want the string pump", data["device"])
	}
}

func assertNumber(t *testing.T, name string, v any, want float64) {
	t.Helper()
	var f float64
	switch n := v.(type) {
	case int64:
		f = float64(n)
	case uint64:
		f = float64(n)
	case float64:
		f = n
	case float32:
		f = float64(n)
	default:
		t.Fatalf("%s = %#v (%T), want the number %v", name, v, v, want)
	}
	if f != want {
		t.Fatalf("%s = %v, want %v", name, f, want)
	}
}
