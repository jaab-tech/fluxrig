// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package codec

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/moov-io/iso8583"
	"github.com/moov-io/iso8583/field"
)

// A positional composite is a fixed-width field split into parts by position,
// such as a processing code's transaction type and two account types. It has no
// tag, so a TLV composite is never mistaken for one.
//
// On the fluxMsg such a field's value is its digits, the parts read in order, so a
// reader sees "010000" and not packed bytes. Encoding takes the digits back and
// packs each part with the encoding it declares.

// isPositionalComposite reports whether a message or spec field is a positional
// composite.
func isPositionalComposite(f field.Field) bool {
	c, ok := f.(*field.Composite)
	if !ok || c == nil || c.Spec() == nil {
		return false
	}
	// A TLV composite declares its tags' encoding (BerTLVTag); a positional one
	// has no tag encoding, though the wire builder still gives it a tag section.
	tag := c.Spec().Tag
	return tag == nil || tag.Enc == nil
}

// positionalDigits concatenates a positional composite's parts, in position order.
func positionalDigits(c *field.Composite) (string, error) {
	subs := c.GetSubfields()
	keys := make([]int, 0, len(subs))
	byKey := make(map[int]field.Field, len(subs))
	for k, sub := range subs {
		n, err := strconv.Atoi(k)
		if err != nil {
			return "", fmt.Errorf("positional part %q is not numbered", k)
		}
		keys = append(keys, n)
		byKey[n] = sub
	}
	sort.Ints(keys)

	var b strings.Builder
	for _, n := range keys {
		s, err := byKey[n].String()
		if err != nil {
			return "", fmt.Errorf("positional part %d: %w", n, err)
		}
		b.WriteString(s)
	}
	return b.String(), nil
}

// packPositional writes a positional composite's value as its parts' bytes, the
// form Composite.SetBytes reads back: each part takes its own length of the value
// and packs it with its own encoding, so a BCD part packs two digits to a byte and
// an ASCII part carries them as they are.
func packPositional(spec field.Field, value string) ([]byte, error) {
	subs := spec.Spec().Subfields
	keys := make([]int, 0, len(subs))
	for k := range subs {
		n, err := strconv.Atoi(k)
		if err != nil {
			return nil, fmt.Errorf("positional part %q is not numbered", k)
		}
		keys = append(keys, n)
	}
	sort.Ints(keys)

	var out []byte
	offset := 0
	for _, n := range keys {
		part := subs[strconv.Itoa(n)]
		width := part.Spec().Length
		if offset+width > len(value) {
			return nil, fmt.Errorf("positional value %q is shorter than its parts: part %d needs %d more characters", value, n, offset+width-len(value))
		}
		inst := field.NewInstanceOf(part)
		if err := inst.SetBytes([]byte(value[offset : offset+width])); err != nil {
			return nil, fmt.Errorf("positional part %d: %w", n, err)
		}
		packed, err := inst.Pack()
		if err != nil {
			return nil, fmt.Errorf("positional part %d: %w", n, err)
		}
		out = append(out, packed...)
		offset += width
	}
	if offset != len(value) {
		return nil, fmt.Errorf("positional value %q is longer than its parts, which take %d characters", value, offset)
	}
	return out, nil
}

// setField writes a value into a message field. A positional composite takes its
// parts packed; every other field takes the value as it is.
func setField(isoMsg *iso8583.Message, spec *iso8583.MessageSpec, id int, value string) error {
	if spec != nil {
		if sf, ok := spec.Fields[id]; ok && isPositionalComposite(sf) {
			packed, err := packPositional(sf, value)
			if err != nil {
				return err
			}
			return isoMsg.BinaryField(id, packed)
		}
	}
	return isoMsg.Field(id, value)
}
