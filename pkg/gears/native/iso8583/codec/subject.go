// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package codec

import (
	"fmt"
	"strings"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
)

// subject reads a decoded fluxMsg the way a `when` expression addresses it.
//
// The codec already writes every element under `iso8583.field.<n>` and every
// subfield of a composite under `iso8583.field.<n>.<tag>`, which is the same
// shape a path in the language has. A field with positional parts that is not a
// composite holds its parts only in its whole value, so a path to one of its
// parts is cut from that value, at the place the spec gives the part.
type subject struct {
	mti string
	msg *fluxmsg.FluxMsg
	// parts cuts a positional field into its parts. Nil reads stored keys only.
	parts func(id int, whole string) ([]string, map[string]string, bool)
}

func (s subject) MTI() string { return s.mti }

func (s subject) Field(de int, subs []string) (string, bool) {
	key := fmt.Sprintf("iso8583.field.%d", de)
	if len(subs) > 0 {
		key += "." + strings.Join(subs, ".")
	}
	v, ok := s.msg.Get(key)
	if !ok {
		return s.positionalPart(de, subs)
	}
	// A binary element -- a PIN block, a MAC, an EMV tag -- is held as bytes so
	// it survives the bus. A rule comparing one compares the characters it
	// carries, which is what a spec writing `field(52) == '...'` means.
	if b, isBytes := toBytes(v); isBytes {
		return string(b), true
	}
	if str, isStr := v.(string); isStr {
		return str, true
	}
	// Present, and not something a comparison can read. Absent would be the
	// wrong answer: `present(n)` must still say it is there.
	return fmt.Sprint(v), true
}

// positionalPart reads one part of a field that holds its parts only in its
// whole value.
func (s subject) positionalPart(de int, subs []string) (string, bool) {
	if len(subs) != 1 || s.parts == nil {
		return "", false
	}
	whole, ok := s.msg.Get(fmt.Sprintf("iso8583.field.%d", de))
	if !ok {
		return "", false
	}
	text, isStr := whole.(string)
	if !isStr {
		return "", false
	}
	_, parts, ok := s.parts(de, text)
	if !ok {
		return "", false
	}
	part, ok := parts[subs[0]]
	return part, ok
}
