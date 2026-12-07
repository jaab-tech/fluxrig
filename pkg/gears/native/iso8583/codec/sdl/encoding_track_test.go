// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package sdl

import (
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	"github.com/moov-io/iso8583"
)

// A synthetic track: the standard test PAN, the separator, then the rest.
const testTrack = "4111111111111111=291220112345678"

// The same track packed: digits two per byte, the separator as nibble 0xD.
const testTrackPacked = "4111111111111111d291220112345678"

func TestTrackBCDEncodeWritesSeparatorAsNibbleD(t *testing.T) {
	got, err := trackBCDEncoder{}.Encode([]byte(testTrack))
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if hex.EncodeToString(got) != testTrackPacked {
		t.Fatalf("encode = %x, want %s", got, testTrackPacked)
	}
}

func TestTrackBCDDecodeReadsNibbleDAsSeparator(t *testing.T) {
	packed, err := hex.DecodeString(testTrackPacked)
	if err != nil {
		t.Fatal(err)
	}
	got, read, err := trackBCDEncoder{}.Decode(packed, len(testTrack))
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if string(got) != testTrack {
		t.Fatalf("decode = %q, want %q", got, testTrack)
	}
	if read != 16 {
		t.Fatalf("decode read %d bytes, want 16", read)
	}
}

func TestTrackBCDRejectsLetterDAsSeparator(t *testing.T) {
	if _, err := (trackBCDEncoder{}).Encode([]byte("4111111111111111D291220112345678")); err == nil {
		t.Fatal("encode accepted the letter D, which is not a BCD separator")
	}
}

// 0xF is the BCD filler, not an error: it ends an odd-length value, as in
// Moov's standard BCD. So it is not in this list.
func TestTrackBCDRejectsNonSeparatorNibbles(t *testing.T) {
	for _, bad := range []string{"4a", "4b", "4c", "4e"} {
		src, _ := hex.DecodeString(bad)
		if _, _, err := (trackBCDEncoder{}).Decode(src, 2); err == nil {
			t.Fatalf("decode accepted nibble in %s", bad)
		}
	}
}

func TestTrackBCDOddLengthIsRightAligned(t *testing.T) {
	got, err := trackBCDEncoder{}.Encode([]byte("123"))
	if err != nil {
		t.Fatal(err)
	}
	if hex.EncodeToString(got) != "0123" {
		t.Fatalf("encode odd = %x, want 0123", got)
	}
	back, _, err := trackBCDEncoder{}.Decode(got, 3)
	if err != nil {
		t.Fatal(err)
	}
	if string(back) != "123" {
		t.Fatalf("decode odd = %q, want 123", back)
	}
}

// The spec declares DE 35 as enc BCDTrack. Unpacking a hand-built message
// shows the whole path: the spec loads, the field length counts digits, and
// the separator comes back as '='.
func TestTrackBCDSpecUnpacksSeparator(t *testing.T) {
	path := filepath.Join("testdata", "track_bcd.yaml")
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	spec, _, err := LoadSpecContent(content, "")
	if err != nil {
		t.Fatalf("load spec: %v", err)
	}

	// MTI 0200 (BCD), bitmap with fields 2 and 35, DE 2 as LL=16 PAN,
	// DE 35 as LL=32 digits (16 packed bytes).
	msgHex := "0200" +
		"4000000020000000" +
		"16" + "4111111111111111" +
		"32" + testTrackPacked
	msg, err := hex.DecodeString(msgHex)
	if err != nil {
		t.Fatal(err)
	}

	isoMsg := iso8583.NewMessage(spec)
	if err = isoMsg.Unpack(msg); err != nil {
		t.Fatalf("unpack: %v", err)
	}
	track, err := isoMsg.GetString(35)
	if err != nil {
		t.Fatalf("get field 35: %v", err)
	}
	if track != testTrack {
		t.Fatalf("field 35 = %q, want %q", track, testTrack)
	}
}
