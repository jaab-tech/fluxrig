// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package codec

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"

	"github.com/moov-io/iso8583"
	iso8583errors "github.com/moov-io/iso8583/errors"
	"github.com/moov-io/iso8583/field"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/gears/native/iso8583/codec/sdl"
	"github.com/jaab-tech/fluxrig/pkg/tap"
)

// Inspection is one frame read with a spec, outside any scenario: what a tap
// would show for it, where each element sits in the frame, and the rules of
// the spec that the message breaks.
type Inspection struct {
	// View is what a tap on a decoding codec with the same spec shows.
	View tap.View
	// Spans place the MTI, the bitmap and each field in the frame, in the
	// order the frame carries them.
	Spans []Span
	// Read is how many bytes of the frame the spec accounts for. Trailing is
	// what is left after the last field: bytes the spec does not read, which
	// an unpack does not report.
	Read     int
	Trailing int
	// Violations are the semantic rules of the spec that the message breaks.
	// RulesChecked is false when the spec has no rules or they do not compile.
	Violations   []sdl.Violation
	RulesChecked bool
	// Failure is where reading stopped, when the spec cannot read the whole
	// frame. The View and the Spans then hold what was read before it, and
	// Trailing counts the bytes from the element that failed to the end.
	// The rules are not checked: the fields after it are unknown.
	Failure *Failure
}

// Failure is the element the spec could not read: the MTI (ID 0), the bitmap
// (ID 1) or a field, where it starts in the frame, and why.
type Failure struct {
	ID     int
	Offset int
	Reason string
}

// Span is one element of the frame: the MTI (ID 0), the bitmap (ID 1) or a
// field.
type Span struct {
	ID     int
	Offset int
	Length int
	// Hex is the bytes the frame carries for the element. Empty when Masked.
	Hex    string
	Masked bool
	// Exact says that packing the element again gives the same bytes. When it
	// is false the spec reads the bytes but writes the value back otherwise,
	// for example hex digits in the other case. The offsets are exact either
	// way: each length is what reading the element took.
	Exact bool
}

// Inspect reads one frame with the spec in content, as a decoding codec with
// that spec would, and lays it out. Sensitive values are masked unless clear
// is set. It keeps nothing and logs nothing about the frame.
//
// A frame the spec cannot read whole is still laid out up to the element
// where reading stopped, which Failure names. Inspect returns an error only
// for an empty frame, a spec that does not load, or an unpack that panics.
//
// Inspect reads the spec for each call. To read many frames with one spec,
// Compile it once and call Spec.Inspect.
func Inspect(content, raw []byte, clear bool) (Inspection, error) {
	if len(raw) == 0 {
		return Inspection{}, errors.New("codec: inspect: the frame is empty")
	}
	spec, err := Compile(content)
	if err != nil {
		return Inspection{}, err
	}
	return spec.Inspect(raw, clear)
}

// Spec is a spec read once for Inspect. Like the spec of a codec gear, one
// Spec serves any number of frames, from any number of goroutines.
type Spec struct {
	moovSpec *iso8583.MessageSpec
	meta     *sdl.FieldMeta
	// validator checks the semantic rules; nil when the spec has none or
	// they do not compile.
	validator *sdl.Validator
}

// Compile reads the spec in content for Inspect: its wire layout and its
// semantic rules.
func Compile(content []byte) (*Spec, error) {
	moovSpec, meta, err := sdl.LoadSpecContent(content, "")
	if err != nil {
		return nil, fmt.Errorf("codec: inspect: load the spec: %w", err)
	}
	sdl.MakeNilSafe(moovSpec) // what patchMoovSpecForDecode does for a gear
	out := &Spec{moovSpec: moovSpec, meta: meta}
	if semantic, errS := sdl.ParseSemantic(content); errS == nil {
		if v, errV := sdl.NewValidator(semantic); errV == nil {
			out.validator = v
		}
	}
	return out, nil
}

// Inspect reads one frame with the spec, as the function Inspect does.
func (s *Spec) Inspect(raw []byte, clear bool) (Inspection, error) {
	var out Inspection
	if len(raw) == 0 {
		return out, errors.New("codec: inspect: the frame is empty")
	}
	g := &Gear{
		logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		moovSpec:  s.moovSpec,
		meta:      s.meta,
		direction: "decode",
	}
	meta := s.meta
	var err error

	msg := fluxmsg.New()
	msg.RawPayload = append([]byte(nil), raw...)
	isoMsg, unpackErr := g.unpack(msg)
	if isoMsg == nil {
		return out, fmt.Errorf("codec: inspect: %w", unpackErr)
	}
	stop := -1 // the element that failed; -1 when the frame was read whole
	if unpackErr != nil {
		var ue *iso8583errors.UnpackError
		if !errors.As(unpackErr, &ue) {
			return out, fmt.Errorf("codec: inspect: %w", unpackErr)
		}
		id, convErr := strconv.Atoi(ue.FieldID)
		if convErr != nil {
			return out, fmt.Errorf("codec: inspect: %w", unpackErr)
		}
		stop = id
	}

	mti := ""
	if stop != 0 {
		var keep func(int) bool
		if stop > 0 {
			keep = func(id int) bool { return id < stop }
		}
		if mti, err = g.fillSafely(isoMsg, msg, keep); err != nil {
			return out, fmt.Errorf("codec: inspect: %w", err)
		}
	}
	if stop == 0 {
		// Nothing was read, and TapView would decode the bytes again to find
		// an MTI. The view is the spec's, with the frame.
		out.View, err = g.TapView(fluxmsg.New(), clear)
		out.View.Raw = append([]byte(nil), raw...)
	} else {
		out.View, err = g.TapView(msg, clear)
	}
	if err != nil {
		return out, fmt.Errorf("codec: inspect: %w", err)
	}

	out.Spans, out.Read = spansOf(isoMsg, raw, meta.SecureIDs, clear, stop)
	if out.Read < len(raw) {
		out.Trailing = len(raw) - out.Read
	}
	if stop >= 0 {
		out.Failure = &Failure{ID: stop, Offset: out.Read, Reason: unpackErr.Error()}
		return out, nil
	}

	if s.validator != nil {
		out.Violations = s.validator.Validate(subject{mti: mti, msg: msg, parts: g.positionalParts})
		out.RulesChecked = true
	}
	return out, nil
}

// fillSafely is fill with a panic turned into an error, for a message that
// may have been read only in part.
func (g *Gear) fillSafely(isoMsg *iso8583.Message, msg *fluxmsg.FluxMsg, keep func(int) bool) (mti string, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic while reading the fields: %v", r)
		}
	}()
	mti, _ = g.fill(isoMsg, msg, keep)
	return mti, nil
}

// spansOf reads each element of an unpacked message again, on a fresh copy
// of its field, at its offset, to learn how many bytes it takes. Elements
// follow each other with nothing between them, so each offset is the sum of
// the lengths before it. stop is the element where the unpack failed, or -1:
// spans end before it. It returns the spans and how many bytes they cover.
func spansOf(m *iso8583.Message, raw []byte, secure map[int]bool, clear bool, stop int) (spans []Span, read int) {
	defer func() {
		if r := recover(); r != nil {
			spans, read = nil, 0
		}
	}()
	before := func(id int) bool { return stop < 0 || id < stop }
	at := 0
	add := func(id int, f field.Field) bool {
		n, err := field.NewInstanceOf(f).Unpack(raw[at:])
		if err != nil || n <= 0 || at+n > len(raw) {
			return false
		}
		carried := raw[at : at+n]
		s := Span{ID: id, Offset: at, Length: n}
		if packed, packErr := f.Pack(); packErr == nil {
			s.Exact = bytes.Equal(packed, carried)
		}
		if secure[id] && !clear {
			s.Masked = true
		} else {
			s.Hex = hex.EncodeToString(carried)
		}
		spans = append(spans, s)
		at += n
		return true
	}
	if !before(0) {
		return spans, at
	}
	if f := m.GetField(0); f == nil || !add(0, f) {
		return spans, at
	}
	bitmap := m.Bitmap()
	if !before(1) || bitmap == nil || !add(1, bitmap) {
		return spans, at
	}
	for id := 2; id <= bitmap.Len() && id <= maxFieldID && before(id); id++ {
		if !bitmap.IsSet(id) || bitmap.IsBitmapPresenceBit(id) {
			continue
		}
		f := m.GetField(id)
		if f == nil || !add(id, f) {
			return spans, at
		}
	}
	return spans, at
}
