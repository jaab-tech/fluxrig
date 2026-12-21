// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package codec

import (
	"context"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/tap"
)

const tapPAN = "4111111111111111"

func tapGear(t *testing.T) *Gear {
	t.Helper()
	return initGear(t, "../../../../../../../examples/specs/iso8583-v87-ascii.yaml")
}

func fieldByID(v tap.View, id int) (tap.Field, bool) {
	for _, f := range v.Fields {
		if f.ID == id && f.Sub == "" {
			return f, true
		}
	}
	return tap.Field{}, false
}

// A frame that has not been decoded yet is decoded for the tap, masked by the
// spec, and its raw frame is withheld because it carries a PAN.
func TestTapViewOfARawFrameIsMasked(t *testing.T) {
	g := tapGear(t)
	raw := packed(t, g, "0100", map[int]string{2: tapPAN, 4: "000000010000", 11: "000123", 41: "TERM0001"})
	msg := fluxmsg.New()
	msg.RawPayload = raw

	v, err := g.TapView(msg, false)
	require.NoError(t, err)
	require.Equal(t, "0100", v.MTI)
	require.Equal(t, "iso8583", v.Protocol)
	require.NotEmpty(t, v.SpecHash)

	pan, ok := fieldByID(v, 2)
	require.True(t, ok)
	require.True(t, pan.Masked)
	require.Equal(t, "pan", pan.Alias)
	require.NotContains(t, pan.Value, tapPAN)

	stan, ok := fieldByID(v, 11)
	require.True(t, ok)
	require.False(t, stan.Masked)
	require.Equal(t, "000123", stan.Value)

	require.Empty(t, v.Raw, "a masked view must not carry a frame with a PAN in it")
	require.True(t, v.RawWithheld)
	require.NotContains(t, strings.ToUpper(hex.EncodeToString(v.Raw)), strings.ToUpper(hex.EncodeToString([]byte(tapPAN))))

	require.Equal(t, tap.FlowRequest, v.Flow)
	require.Equal(t, "0110", v.PairsWith)
	require.Equal(t, "000123|TERM0001", v.Key)
	require.Empty(t, msg.Data, "the tap decoded the caller's message in place")
}

// A clear view shows every value and the raw frame.
func TestTapViewClear(t *testing.T) {
	g := tapGear(t)
	raw := packed(t, g, "0100", map[int]string{2: tapPAN, 11: "000123", 41: "TERM0001"})
	msg := fluxmsg.New()
	msg.RawPayload = raw

	v, err := g.TapView(msg, true)
	require.NoError(t, err)
	pan, _ := fieldByID(v, 2)
	require.False(t, pan.Masked)
	require.Equal(t, tapPAN, pan.Value)
	require.Equal(t, raw, v.Raw)
	require.False(t, v.RawWithheld)
}

// A frame with no sensitive field keeps its raw frame in a masked view.
func TestTapViewKeepsRawWithoutSensitiveFields(t *testing.T) {
	g := tapGear(t)
	raw := packed(t, g, "0800", map[int]string{11: "000001", 70: "301"})
	msg := fluxmsg.New()
	msg.RawPayload = raw

	v, err := g.TapView(msg, false)
	require.NoError(t, err)
	require.Equal(t, raw, v.Raw)
	require.False(t, v.RawWithheld)
}

// A decoded message (the output of a decoding codec) is read as it is, and its
// response pairs with the request by the same key.
func TestTapViewOfADecodedResponse(t *testing.T) {
	g := tapGear(t)
	raw := packed(t, g, "0110", map[int]string{11: "000123", 39: "00", 41: "TERM0001"})
	msg := fluxmsg.New()
	msg.RawPayload = raw
	out, err := g.Process(context.Background(), msg)
	require.NoError(t, err)
	require.NotNil(t, out)

	v, err := g.TapView(out, false)
	require.NoError(t, err)
	require.Equal(t, "0110", v.MTI)
	require.Equal(t, tap.FlowResponse, v.Flow)
	require.Equal(t, "0100", v.PairsWith)
	require.Equal(t, "000123|TERM0001", v.Key)
	rc, ok := fieldByID(v, 39)
	require.True(t, ok)
	require.Equal(t, "00", rc.Value)
}

// The input of an encoding codec carries fields by alias only.
func TestTapViewOfFieldsByAlias(t *testing.T) {
	g := tapGear(t)
	msg := fluxmsg.New()
	require.NoError(t, msg.Set("mti", "0100"))
	require.NoError(t, msg.Set("pan", tapPAN))
	require.NoError(t, msg.Set("stan", "000777"))
	require.NoError(t, msg.Set("terminal_id", "TERM0002"))

	v, err := g.TapView(msg, false)
	require.NoError(t, err)
	require.Equal(t, "0100", v.MTI)
	pan, ok := fieldByID(v, 2)
	require.True(t, ok)
	require.True(t, pan.Masked)
	require.Equal(t, "000777|TERM0002", v.Key)
	require.Empty(t, v.Raw)
	require.False(t, v.RawWithheld, "there was no frame to withhold")
}

// A composite field shows whole and part by part, in the order of the spec, so a
// view can name each part and its value from the spec.
func TestTapViewCarriesTheParts(t *testing.T) {
	g := tapGear(t)
	raw := packed(t, g, "0100", map[int]string{2: tapPAN, 3: "011020", 4: "000000010000", 11: "000123", 41: "TERM0001"})
	msg := fluxmsg.New()
	msg.RawPayload = raw

	v, err := g.TapView(msg, false)
	require.NoError(t, err)
	whole, ok := fieldByID(v, 3)
	require.True(t, ok)
	require.Equal(t, "011020", whole.Value)
	var parts []string
	for _, f := range v.Fields {
		if f.ID == 3 && f.Sub != "" {
			parts = append(parts, f.Sub+"="+f.Value)
		}
	}
	require.Equal(t, []string{"1=01", "2=10", "3=20"}, parts)
}
