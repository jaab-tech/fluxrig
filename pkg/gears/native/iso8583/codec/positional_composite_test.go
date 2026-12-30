// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package codec

import (
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
)

// DE 3 as three positional BCD parts. Its wire layout and its semantic parts are
// declared on the field, the way the simulator's spec declares them.
const positionalSpec = `spec:
  id: positional
  name: positional
  version: 1.0.0
  wire:
    format: moov
  messages:
    catalog:
      "0200": {name: Request, flow: request, pairs_with: "0210"}
      "0210": {name: Response, flow: response, pairs_with: "0200"}
  fields:
    0:
      name: MTI
      alias: mti
      wire: {type: String, length: 4, enc: BCD, prefix: BCD.Fixed}
    1:
      name: Bitmap
      wire: {type: Bitmap, length: 8, enc: Binary, prefix: Binary.Fixed}
    3:
      name: PROCESSING CODE
      alias: processing_code
      subfields:
        layout: positional
        parts:
          - {name: Transaction type}
          - {name: Account type, from}
          - {name: Account type, to}
      wire:
        type: Composite
        length: 3
        prefix: BCD.Fixed
        subfields:
          layout: positional
          parts:
            - {from: 1, to: 2, enc: BCD, prefix: BCD.Fixed}
            - {from: 3, to: 4, enc: BCD, prefix: BCD.Fixed}
            - {from: 5, to: 6, enc: BCD, prefix: BCD.Fixed}
`

// The processing code reads back as its digits, and encodes to the same bytes.
func TestPositionalCompositeSurvivesTheRoundTrip(t *testing.T) {
	path := writeSpec(t, positionalSpec)
	g := newTLVCodec(t, path)

	// MTI 0200 in BCD, bitmap with bit 3 only, then DE 3 as 010000 packed as 01 00 00.
	original, err := hex.DecodeString("0200" + "2000000000000000" + "010000")
	require.NoError(t, err)

	in := &fluxmsg.FluxMsg{Data: map[string]any{}, Metadata: map[string]string{}, RawPayload: original}
	_, _, err = g.decode(in)
	require.NoError(t, err, "decode must accept a positional composite")

	// The fluxMsg carries the readable digits, not the packed bytes.
	val, ok := in.Get("processing_code")
	require.True(t, ok, "the composite is exposed under its alias")
	assert.Equal(t, "010000", val, "the value is the digits of its parts, read in order")

	out := &fluxmsg.FluxMsg{Data: in.Data, Metadata: map[string]string{"iso8583.mti": "0200"}}
	_, _, err = g.encode(out)
	require.NoError(t, err)
	assert.Equal(t, hex.EncodeToString(original), hex.EncodeToString(out.RawPayload),
		"re-encoded message must be byte-identical")
}

// The same processing code as an ASCII composite. Each part packs with its own
// encoding, so the digits travel as text and not as BCD.
const positionalASCIISpec = `spec:
  id: positional-ascii
  name: positional-ascii
  version: 1.0.0
  wire:
    format: moov
  messages:
    catalog:
      "0200": {name: Request, flow: request, pairs_with: "0210"}
      "0210": {name: Response, flow: response, pairs_with: "0200"}
  fields:
    0:
      name: MTI
      alias: mti
      wire: {type: String, length: 4, enc: ASCII, prefix: ASCII.Fixed}
    1:
      name: Bitmap
      wire: {type: Bitmap, length: 8, enc: Binary, prefix: Binary.Fixed}
    3:
      name: PROCESSING CODE
      alias: processing_code
      wire:
        type: Composite
        length: 6
        prefix: ASCII.Fixed
        subfields:
          layout: positional
          parts:
            - {from: 1, to: 2, enc: ASCII, prefix: ASCII.Fixed}
            - {from: 3, to: 4, enc: ASCII, prefix: ASCII.Fixed}
            - {from: 5, to: 6, enc: ASCII, prefix: ASCII.Fixed}
`

func TestPositionalCompositePacksWithThePartsEncoding(t *testing.T) {
	g := newTLVCodec(t, writeSpec(t, positionalASCIISpec))

	out := &fluxmsg.FluxMsg{
		Data:     map[string]any{"processing_code": "011020"},
		Metadata: map[string]string{"iso8583.mti": "0200"},
	}
	_, _, err := g.encode(out)
	require.NoError(t, err)
	bitmap, err := hex.DecodeString("2000000000000000")
	require.NoError(t, err)
	assert.Equal(t, "0200"+string(bitmap)+"011020", string(out.RawPayload),
		"an ASCII composite carries its digits as text")

	in := &fluxmsg.FluxMsg{Data: map[string]any{}, Metadata: map[string]string{}, RawPayload: out.RawPayload}
	_, _, err = g.decode(in)
	require.NoError(t, err)
	val, ok := in.Get("processing_code")
	require.True(t, ok)
	assert.Equal(t, "011020", val)
}

// A value that does not fill the parts exactly is refused with the reason, not
// packed into a frame the peer reads differently.
func TestPositionalCompositeRefusesAValueOfTheWrongLength(t *testing.T) {
	g := newTLVCodec(t, writeSpec(t, positionalASCIISpec))
	for _, v := range []string{"0110", "01102030"} {
		out := &fluxmsg.FluxMsg{
			Data:     map[string]any{"processing_code": v},
			Metadata: map[string]string{"iso8583.mti": "0200"},
		}
		_, _, err := g.encode(out)
		require.Error(t, err, "value %q", v)
		assert.Contains(t, err.Error(), "parts", "value %q", v)
	}
}
