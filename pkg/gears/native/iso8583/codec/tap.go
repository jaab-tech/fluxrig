// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package codec

import (
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/moov-io/iso8583/field"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/tap"
)

var _ tap.Viewer = (*Gear)(nil)

// maxFieldID is the highest field number of an ISO 8583 message with a
// secondary bitmap.
const maxFieldID = 128

// TapView builds the copy of one message for a tap. The codec holds the spec, so
// it is the gear that knows which values are sensitive: each one is masked unless
// clear is set. A message that has not been decoded yet (the input of a decoding
// codec) is decoded here, on a copy, only because a tap is open.
//
// The codec does not record where each field sits in the frame, so a masked view
// withholds the raw frame of a message that carries a sensitive value.
func (g *Gear) TapView(msg *fluxmsg.FluxMsg, clear bool) (tap.View, error) {
	if g.meta == nil {
		return tap.View{}, errors.New("codec: no spec is loaded")
	}
	v := tap.View{
		Protocol:    g.meta.Protocol,
		SpecID:      g.meta.SpecID,
		SpecVersion: g.meta.SpecVersion,
		SpecHash:    g.meta.SpecHash,
	}

	src := msg
	if _, ok := g.fieldValue(msg, 0); !ok && len(msg.RawPayload) > 0 {
		decoded := fluxmsg.New()
		decoded.RawPayload = msg.RawPayload
		if _, _, err := g.decode(decoded); err != nil {
			return v, fmt.Errorf("codec: decode for the tap: %w", err)
		}
		src = decoded
	}

	sensitive := false
	for id := 0; id <= maxFieldID; id++ {
		val, ok := g.fieldValue(src, id)
		if !ok {
			continue
		}
		secure := g.meta.SecureIDs[id]
		if secure {
			sensitive = true
		}
		if id == 0 {
			v.MTI = render(val)
			continue
		}
		v.Fields = append(v.Fields, g.tapFields(id, val, secure && !clear)...)
		v.Fields = append(v.Fields, g.tapParts(src, id, render(val), secure && !clear)...)
	}

	if len(msg.RawPayload) > 0 {
		if clear || !sensitive {
			v.Raw = append([]byte(nil), msg.RawPayload...)
		} else {
			v.RawWithheld = true
		}
	}

	if f, ok := g.meta.Flows[v.MTI]; ok {
		v.Flow, v.PairsWith = f.Flow, f.PairsWith
	}
	v.Key = g.correlationKey(src)
	return v, nil
}

// fieldValue reads one field of a message: by its number, as a decoding codec
// writes it, or by its alias, as the input of an encoding codec carries it.
func (g *Gear) fieldValue(msg *fluxmsg.FluxMsg, id int) (any, bool) {
	if val, ok := msg.Get(fmt.Sprintf("iso8583.field.%d", id)); ok {
		return val, true
	}
	if alias, ok := g.meta.Aliases[id]; ok {
		return msg.Get(alias)
	}
	return nil, false
}

// tapFields turns one field into the tap's fields: one entry, or one per
// subfield when the value is a composite.
func (g *Gear) tapFields(id int, val any, mask bool) []tap.Field {
	sub, ok := val.(map[string]any)
	if !ok {
		return []tap.Field{g.tapField(id, "", g.meta.Aliases[id], val, mask)}
	}
	keys := make([]string, 0, len(sub))
	for k := range sub {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]tap.Field, 0, len(keys))
	for _, k := range keys {
		out = append(out, g.tapField(id, k, g.meta.SubAliases[id][k], sub[k], mask))
	}
	return out
}

// tapParts gives the parts of a field that the wire layer of the spec divides,
// in the order of the spec, so a view can name each part and its value. A
// composite is read from the parts a decoding codec writes beside the whole
// field (iso8583.field.<id>.<part>). A positional field that the wire layer
// divides by fixed lengths is cut at those lengths, when they add up to the
// length of its value; otherwise it shows whole only.
func (g *Gear) tapParts(msg *fluxmsg.FluxMsg, id int, whole string, mask bool) []tap.Field {
	if g.moovSpec == nil {
		return nil
	}
	f, ok := g.moovSpec.Fields[id]
	if !ok || f == nil || f.Spec() == nil || len(f.Spec().Subfields) == 0 {
		return nil
	}
	subs := f.Spec().Subfields
	keys := make([]string, 0, len(subs))
	for k := range subs {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return partLess(keys[i], keys[j]) })

	var out []tap.Field
	for _, k := range keys {
		if val, found := msg.Get(fmt.Sprintf("iso8583.field.%d.%s", id, k)); found {
			out = append(out, g.tapField(id, k, g.meta.SubAliases[id][k], val, mask))
		}
	}
	if len(out) > 0 {
		return out
	}
	keys, parts, ok := g.positionalParts(id, whole)
	if !ok {
		return nil
	}
	for _, k := range keys {
		out = append(out, g.tapField(id, k, g.meta.SubAliases[id][k], parts[k], mask))
	}
	return out
}

// positionalParts cuts the value of a field whose spec gives it positional
// parts but no Moov composite, such as a processing code that must still
// accept a short value. It returns the part keys in order and the value of
// each. It answers false for a composite, for a part with no fixed length, and
// for a value whose length is not the sum of the parts: a cut that does not
// fit is not a reading of the field.
func (g *Gear) positionalParts(id int, whole string) ([]string, map[string]string, bool) {
	if g.moovSpec == nil {
		return nil, nil, false
	}
	f, ok := g.moovSpec.Fields[id]
	if !ok || f == nil || f.Spec() == nil || len(f.Spec().Subfields) == 0 {
		return nil, nil, false
	}
	if _, composite := f.(*field.Composite); composite {
		return nil, nil, false
	}
	subs := f.Spec().Subfields
	keys := make([]string, 0, len(subs))
	for k := range subs {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return partLess(keys[i], keys[j]) })
	total := 0
	for _, k := range keys {
		n := subs[k].Spec().Length
		if n <= 0 {
			return nil, nil, false
		}
		total += n
	}
	if total != len(whole) {
		return nil, nil, false
	}
	parts := make(map[string]string, len(keys))
	at := 0
	for _, k := range keys {
		n := subs[k].Spec().Length
		parts[k] = whole[at : at+n]
		at += n
	}
	return keys, parts, true
}

// partLess orders part keys as numbers when both are, and as text otherwise, so
// that part 10 comes after part 9.
func partLess(a, b string) bool {
	na, errA := strconv.Atoi(a)
	nb, errB := strconv.Atoi(b)
	if errA == nil && errB == nil {
		return na < nb
	}
	return a < b
}

func (g *Gear) tapField(id int, sub, alias string, val any, mask bool) tap.Field {
	s := render(val)
	if mask {
		s = maskValue(s)
	}
	return tap.Field{ID: id, Sub: sub, Alias: alias, Value: s, Masked: mask}
}

// correlationKey joins the values of the spec's correlate_on fields. It is empty
// when the spec names none or the message lacks one of them.
func (g *Gear) correlationKey(msg *fluxmsg.FluxMsg) string {
	if len(g.meta.CorrelateOn) == 0 {
		return ""
	}
	parts := make([]string, 0, len(g.meta.CorrelateOn))
	for _, alias := range g.meta.CorrelateOn {
		val, ok := msg.Get(alias)
		if !ok {
			id, known := g.meta.IDByAlias[alias]
			if !known {
				return ""
			}
			if val, ok = msg.Get(fmt.Sprintf("iso8583.field.%d", id)); !ok {
				return ""
			}
		}
		parts = append(parts, render(val))
	}
	return strings.Join(parts, "|")
}

// render writes a decoded value as text: bytes in hex, the rest as printed.
func render(val any) string {
	switch x := val.(type) {
	case string:
		return x
	case []byte:
		return hex.EncodeToString(x)
	default:
		return fmt.Sprint(x)
	}
}
