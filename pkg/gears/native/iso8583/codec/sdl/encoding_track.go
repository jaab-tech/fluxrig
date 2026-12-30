// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package sdl

import (
	"fmt"

	"github.com/moov-io/iso8583/encoding"
	"github.com/moov-io/iso8583/specs"
	"github.com/moov-io/iso8583/utils"
	"github.com/yerden/go-util/bcd"
)

// trackEncodingName is the wire `enc` value for BCD-packed track data.
const trackEncodingName = "BCDTrack"

// trackBCD is BCD with the magnetic stripe field separator. The separator is
// packed as nibble 0xD and written as '=' in text, which is how BCD-packed
// Track 2 is carried on the wire by the devices and systems that emit it.
// The letter 'D' is not accepted: it is not a separator in BCD text.
var trackBCD = &bcd.BCD{
	Map: map[byte]byte{
		'0': 0x0, '1': 0x1, '2': 0x2, '3': 0x3, '4': 0x4,
		'5': 0x5, '6': 0x6, '7': 0x7, '8': 0x8, '9': 0x9,
		'=': 0xd,
	},
	SwapNibbles: false,
	Filler:      0xf,
}

var (
	trackEncoder = bcd.NewEncoder(trackBCD)
	trackDecoder = bcd.NewDecoder(trackBCD)
)

// trackBCDEncoder mirrors Moov's BCD encoder, the only difference being the
// alphabet: digits and '=' instead of digits alone.
type trackBCDEncoder struct{}

var _ encoding.Encoder = trackBCDEncoder{}

func (trackBCDEncoder) Encode(src []byte) ([]byte, error) {
	if len(src)%2 != 0 {
		src = append([]byte("0"), src...)
	}

	dst := make([]byte, bcd.EncodedLen(len(src)))
	n, err := trackEncoder.Encode(dst, src)
	if err != nil {
		return nil, utils.NewSafeError(err, "failed to perform track BCD encoding")
	}

	return dst[:n], nil
}

func (trackBCDEncoder) Decode(src []byte, length int) ([]byte, int, error) {
	if length < 0 {
		return nil, 0, fmt.Errorf("length should be positive, got %d", length)
	}

	decodedLen := length
	if length%2 != 0 {
		decodedLen++
	}

	read := bcd.EncodedLen(decodedLen)
	if len(src) < read {
		return nil, 0, fmt.Errorf("not enough data to decode. expected len %d, got %d", read, len(src))
	}

	dst := make([]byte, decodedLen)
	if _, err := trackDecoder.Decode(dst, src[:read]); err != nil {
		return nil, 0, utils.NewSafeError(err, "failed to perform track BCD decoding")
	}

	// BCD is right aligned: drop the leading pad digit of an odd length.
	return dst[decodedLen-length:], read, nil
}

func init() {
	// Moov resolves a spec's `enc` names through this table when it imports
	// the wire document. Registering here lets a spec declare
	// `enc: BCDTrack` without a fork of the library.
	specs.EncodingsExtToInt[trackEncodingName] = trackBCDEncoder{}
}
