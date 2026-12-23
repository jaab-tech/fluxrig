// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package codec

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/moov-io/iso8583/field"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/gears/native/iso8583/codec/sdl"
)

// MaxPackValue bounds one field value in a message document. The longest
// ISO 8583 length prefix is three digits, so no field holds more than 999
// bytes, written as at most twice that in hex.
const MaxPackValue = 2 * 999

// Pack builds a frame from a message written as JSON, with the spec in
// content, as an encoding codec with that spec would. The document is
//
//	{"mti": "0200", "fields": {"2": "4111111111111111", "3": {"value": "000000"}}}
//
// A field is named by its number or by the alias the spec gives it, and a
// name the spec does not know is refused rather than dropped. A field written
// as an object takes its "value"; without one, its parts are joined in the
// order of their keys, which is how a positional field is written. A binary
// field is written in hex, as the decoded message shows it. This is the
// document a decoded message gives back, so a decode and a pack go both ways.
func Pack(content, doc []byte) ([]byte, error) {
	mti, fields, err := parseMessageJSON(doc)
	if err != nil {
		return nil, fmt.Errorf("codec: pack: %w", err)
	}
	moovSpec, meta, err := sdl.LoadSpecContent(content, "")
	if err != nil {
		return nil, fmt.Errorf("codec: pack: load the spec: %w", err)
	}
	g := &Gear{
		logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		moovSpec:  moovSpec,
		meta:      meta,
		direction: "encode",
	}
	g.patchMoovSpecForDecode()

	byAlias := make(map[string]int, len(meta.Aliases))
	for id, alias := range meta.Aliases {
		byAlias[alias] = id
	}

	values := map[int]string{}
	seen := map[int]string{}
	var tagged []int // TLV composites: shown as text or as hex, by their bytes
	for _, key := range sortedKeys(fields) {
		id, numErr := strconv.Atoi(key)
		if numErr != nil {
			known, ok := byAlias[key]
			if !ok {
				return nil, fmt.Errorf("codec: pack: the spec has no field named %q", key)
			}
			id = known
		}
		if id < 2 || id > 128 {
			return nil, fmt.Errorf("codec: pack: field %s: a field number is 2 to 128", key)
		}
		wire, ok := moovSpec.Fields[id]
		if !ok {
			return nil, fmt.Errorf("codec: pack: the spec has no field %d", id)
		}
		if other, dup := seen[id]; dup {
			return nil, fmt.Errorf("codec: pack: field %d is written twice, as %q and %q", id, other, key)
		}
		seen[id] = key
		values[id] = fields[key]
		if _, isComposite := wire.(*field.Composite); isComposite && !isPositionalComposite(wire) {
			if _, hexErr := hex.DecodeString(fields[key]); hexErr == nil {
				tagged = append(tagged, id)
			}
		}
	}

	// A decode shows a TLV composite as text when its bytes are text and as
	// hex otherwise, and an ASCII TLV is text that reads as hex. So a tagged
	// field is packed in the reading its bytes suggest, read back, and packed
	// in the other reading when the first does not come back as written.
	asBytes := map[int]bool{}
	for _, id := range tagged {
		raw, _ := hex.DecodeString(values[id])
		asBytes[id] = !utf8.Valid(raw)
	}
	frame, err := g.packValues(mti, values, asBytes)
	if err == nil && (len(tagged) == 0 || g.readsBack(frame, values, tagged)) {
		return frame, nil
	}
	if len(tagged) > 0 {
		flipped := map[int]bool{}
		for _, id := range tagged {
			flipped[id] = !asBytes[id]
		}
		if other, otherErr := g.packValues(mti, values, flipped); otherErr == nil && g.readsBack(other, values, tagged) {
			return other, nil
		}
	}
	if err != nil {
		return nil, fmt.Errorf("codec: pack: %w", err)
	}
	return nil, errors.New("codec: pack: a TLV field does not read back as written")
}

// packValues packs the fields by number. A binary field and a field in
// asBytes take their value as hex.
func (g *Gear) packValues(mti string, values map[int]string, asBytes map[int]bool) (frame []byte, err error) {
	msg := fluxmsg.New()
	msg.Metadata["iso8583.mti"] = mti
	for id, s := range values {
		var val any = s
		if isBinaryField(g.moovSpec.Fields[id]) || asBytes[id] {
			raw, hexErr := hex.DecodeString(s)
			if hexErr != nil {
				return nil, fmt.Errorf("field %d is binary and takes hex: %w", id, hexErr)
			}
			val = raw
		}
		// Every field goes in under its number. The alias loop of the encoder
		// only reads names the message carries, and this one carries none.
		if setErr := msg.Set("iso8583.field."+strconv.Itoa(id), val); setErr != nil {
			return nil, fmt.Errorf("field %d: %w", id, setErr)
		}
	}
	defer func() {
		if r := recover(); r != nil {
			frame, err = nil, fmt.Errorf("panic during pack: %v", r)
		}
	}()
	if _, _, err := g.encode(msg); err != nil {
		return nil, err
	}
	if len(msg.RawPayload) == 0 {
		return nil, errors.New("the spec packed no bytes")
	}
	return msg.RawPayload, nil
}

// readsBack reports whether the fields in ids decode from frame as written.
func (g *Gear) readsBack(frame []byte, values map[int]string, ids []int) (ok bool) {
	defer func() {
		if r := recover(); r != nil {
			ok = false
		}
	}()
	msg := fluxmsg.New()
	msg.RawPayload = append([]byte(nil), frame...)
	if _, _, err := g.decode(msg); err != nil {
		return false
	}
	for _, id := range ids {
		got, present := msg.Get("iso8583.field." + strconv.Itoa(id))
		if !present || !strings.EqualFold(render(got), values[id]) {
			return false
		}
	}
	return true
}

// parseMessageJSON reads the MTI and the fields of a message document. It
// takes the nested form, {"mti": ..., "fields": {...}}, and the flat one, in
// which every key is a field and "mti" or "0" is the MTI. "spec" is ignored:
// the spec is the one the caller chose.
func parseMessageJSON(doc []byte) (string, map[string]string, error) {
	dec := json.NewDecoder(bytes.NewReader(doc))
	dec.UseNumber()
	var top map[string]any
	if err := dec.Decode(&top); err != nil {
		return "", nil, fmt.Errorf("the message is not a JSON object: %w", err)
	}
	if dec.More() {
		return "", nil, errors.New("the message is more than one JSON value")
	}
	raw := top
	if nested, ok := top["fields"]; ok {
		obj, isObj := nested.(map[string]any)
		if !isObj {
			return "", nil, errors.New(`"fields" is an object of fields`)
		}
		raw = obj
	}
	mti := ""
	for _, src := range []map[string]any{top, raw} {
		for _, k := range []string{"mti", "0"} {
			if v, ok := src[k]; ok {
				mti = scalar(v)
			}
		}
	}
	if len(mti) != 4 || strings.Trim(mti, "0123456789") != "" {
		return "", nil, errors.New(`the message needs an "mti" of four digits`)
	}
	fields := map[string]string{}
	for k, v := range raw {
		switch k {
		case "mti", "0", "1", "spec", "fields":
			continue // the MTI, the bitmap the pack computes, and the envelope
		}
		val, err := fieldValue(v)
		if err != nil {
			return "", nil, fmt.Errorf("field %s: %w", k, err)
		}
		if len(val) > MaxPackValue {
			return "", nil, fmt.Errorf("field %s: a value is at most %d characters", k, MaxPackValue)
		}
		fields[k] = val
	}
	if len(fields) == 0 {
		return "", nil, errors.New("the message has no field")
	}
	return mti, fields, nil
}

// fieldValue is the value of one field: a string or a number as written, or
// an object's "value", or its parts joined in key order.
func fieldValue(v any) (string, error) {
	obj, ok := v.(map[string]any)
	if !ok {
		s, isScalar := scalarOK(v)
		if !isScalar {
			return "", errors.New("a value is a string, a number or an object of parts")
		}
		return s, nil
	}
	if whole, ok := obj["value"]; ok {
		s, isScalar := scalarOK(whole)
		if !isScalar {
			return "", errors.New(`"value" is a string or a number`)
		}
		return s, nil
	}
	if len(obj) == 0 {
		return "", errors.New("an object of parts has at least one part")
	}
	var b strings.Builder
	for _, k := range sortedPartKeys(obj) {
		s, isScalar := scalarOK(obj[k])
		if !isScalar {
			return "", fmt.Errorf("part %s is a string or a number", k)
		}
		b.WriteString(s)
	}
	return b.String(), nil
}

func scalar(v any) string {
	s, _ := scalarOK(v)
	return s
}

func scalarOK(v any) (string, bool) {
	switch t := v.(type) {
	case string:
		return t, true
	case json.Number:
		return t.String(), true
	}
	return "", false
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return partLess(keys[i], keys[j]) })
	return keys
}

func sortedPartKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return partLess(keys[i], keys[j]) })
	return keys
}
