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
// packs them with the BCD the parts declare.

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

// packDigitsBCD packs a digit string two digits to a byte, left-padding an odd
// count with a zero, as BCD does.
func packDigitsBCD(digits string) ([]byte, error) {
	for _, r := range digits {
		if r < '0' || r > '9' {
			return nil, fmt.Errorf("positional value %q is not digits", digits)
		}
	}
	if len(digits)%2 == 1 {
		digits = "0" + digits
	}
	out := make([]byte, len(digits)/2)
	for i := range out {
		out[i] = (digits[2*i]-'0')<<4 | (digits[2*i+1] - '0')
	}
	return out, nil
}

// setField writes a value into a message field. A positional composite takes its
// digits packed; every other field takes the value as it is.
func setField(isoMsg *iso8583.Message, spec *iso8583.MessageSpec, id int, value string) error {
	if spec != nil {
		if sf, ok := spec.Fields[id]; ok && isPositionalComposite(sf) {
			packed, err := packDigitsBCD(value)
			if err != nil {
				return err
			}
			return isoMsg.BinaryField(id, packed)
		}
	}
	return isoMsg.Field(id, value)
}
