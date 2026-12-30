// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package codec

import (
	"bytes"
	"errors"
	"testing"
)

var errTestNoRaw = errors.New("no raw bytes")

// A binary field's text form is hex, which is valid UTF-8. It must still be
// stored as its bytes, or the encoder packs the hex text and doubles the field.
func TestStorableBinaryFieldKeepsBytes(t *testing.T) {
	raw := []byte{0x9f, 0x27, 0x01, 0x80}
	got := storable("9f270180", raw, nil, true)
	gotBytes, ok := got.([]byte)
	if !ok {
		t.Fatalf("binary field stored as %T, want []byte", got)
	}
	if !bytes.Equal(gotBytes, raw) {
		t.Fatalf("binary field = %x, want %x", gotBytes, raw)
	}
}

// Text fields keep their string form, so the logs and the routing see text.
func TestStorableTextFieldStaysString(t *testing.T) {
	got := storable("4111111111111111", []byte("4111111111111111"), nil, false)
	if got != "4111111111111111" {
		t.Fatalf("text field stored as %#v, want the string", got)
	}
}

// Text that is not valid UTF-8 cannot cross the bus as a string, so it stays
// bytes even when the wire type is not binary.
func TestStorableInvalidUTF8StaysBytes(t *testing.T) {
	raw := []byte{0xff, 0xfe}
	got := storable(string(raw), raw, nil, false)
	if _, ok := got.([]byte); !ok {
		t.Fatalf("invalid UTF-8 stored as %T, want []byte", got)
	}
}

// Without raw bytes there is nothing to keep, so the text form is returned.
func TestStorableWithoutRawKeepsString(t *testing.T) {
	got := storable("9f27", nil, errTestNoRaw, true)
	if got != "9f27" {
		t.Fatalf("stored %#v, want the string when raw bytes are unavailable", got)
	}
}
