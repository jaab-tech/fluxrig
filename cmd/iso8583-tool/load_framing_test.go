// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"testing"
)

func TestEncodeFrame_ASCII(t *testing.T) {
	p := bytes.Repeat([]byte("a"), 123)
	f, err := encodeFrame(p, 4, true, "big")
	if err != nil {
		t.Fatal(err)
	}
	if string(f[:4]) != "0123" || !bytes.Equal(f[4:], p) {
		t.Fatalf("bad frame: %q", f[:4])
	}
	n, err := parseLengthPrefix(f[:4], true, "big")
	if err != nil || n != 123 {
		t.Fatalf("parse = %d, %v", n, err)
	}
}

func TestEncodeFrame_BinaryRoundTrip(t *testing.T) {
	p := []byte("abc")
	for _, size := range []int{2, 4} {
		for _, e := range []string{"big", "little"} {
			f, err := encodeFrame(p, size, false, e)
			if err != nil {
				t.Fatal(err)
			}
			n, err := parseLengthPrefix(f[:size], false, e)
			if err != nil || n != 3 {
				t.Fatalf("size=%d endian=%s: %d %v", size, e, n, err)
			}
		}
	}
}

func TestParseLengthPrefix_ASCIIMalformed(t *testing.T) {
	for _, h := range []string{"01ab", "\x00\x05\x00\x00", "+123", " 123"} {
		if _, err := parseLengthPrefix([]byte(h), true, "big"); err == nil {
			t.Errorf("expected error for %q", h)
		}
	}
}

func TestEncodeFrame_RefusesAPayloadThatDoesNotFit(t *testing.T) {
	for _, c := range []struct {
		name    string
		payload int
		size    int
		ascii   bool
		fits    bool
	}{
		{"ASCII, the last length of 2 digits", 99, 2, true, true},
		{"ASCII, 100 bytes in 2 digits", 100, 2, true, false},
		{"binary, the last length of 2 bytes", 65535, 2, false, true},
		{"binary, 65536 bytes in 2 bytes", 65536, 2, false, false},
	} {
		_, err := encodeFrame(make([]byte, c.payload), c.size, c.ascii, "big")
		if (err == nil) != c.fits {
			t.Errorf("%s: error = %v, want fits = %v", c.name, err, c.fits)
		}
	}
}

func TestParseLengthPrefix_RefusesALengthAboveTheLimit(t *testing.T) {
	if n, err := parseLengthPrefix([]byte("000065535"), true, "big"); err != nil || n != 65535 {
		t.Errorf("the limit itself: %d, %v", n, err)
	}
	if _, err := parseLengthPrefix([]byte("999999999"), true, "big"); err == nil {
		t.Error("a 9 digit prefix can ask for 1 GB")
	}
	if _, err := parseLengthPrefix([]byte{0xff, 0xff, 0xff, 0xff}, false, "big"); err == nil {
		t.Error("a 4 byte prefix can ask for 4 GB")
	}
}
