// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package fluxmsg

import "unicode/utf8"

// Limits of CopyAsDecoded. A value past them takes the CBOR path, where the
// decoder applies its own limits (32 levels, 131,072 elements).
const (
	copyMaxDepth    = 16
	copyMaxElements = 1 << 16
)

// CopyAsDecoded returns a copy of the message that shares nothing with it and
// is equal to what a CBOR encode and decode of it gives: a positive integer is
// a uint64, a negative one an int64, a float a float64, a list a []any, a
// nested map a map[any]any. A gear that receives a message through memory sees
// the same types as one that receives it from the bus.
//
// ok is false when the message holds something this copy does not cover, such
// as a type with an encoding of its own or text that is not UTF-8. The caller
// then encodes and decodes it, which also reports what is wrong with it.
func (m *FluxMsg) CopyAsDecoded() (c *FluxMsg, ok bool) {
	out := *m
	if m.Metadata != nil {
		if len(m.Metadata) > copyMaxElements {
			return nil, false
		}
		out.Metadata = make(map[string]string, len(m.Metadata))
		for k, v := range m.Metadata {
			if !utf8.ValidString(k) || !utf8.ValidString(v) {
				return nil, false
			}
			out.Metadata[k] = v
		}
	}
	if m.Data != nil {
		if len(m.Data) > copyMaxElements {
			return nil, false
		}
		out.Data = make(map[string]any, len(m.Data))
		for k, v := range m.Data {
			cv, ok := copyValue(v, 0)
			if !ok || !utf8.ValidString(k) {
				return nil, false
			}
			out.Data[k] = cv
		}
	}
	if !utf8.ValidString(m.TraceID) || len(m.Path) > copyMaxElements {
		return nil, false
	}
	out.RawPayload = copyBytes(m.RawPayload)
	if m.Path != nil {
		// One allocation for all the hops.
		hops := make([]Hop, len(m.Path))
		out.Path = make([]*Hop, len(m.Path))
		for i, h := range m.Path {
			if h == nil {
				return nil, false
			}
			hops[i] = *h
			out.Path[i] = &hops[i]
		}
	}
	return &out, true
}

func copyBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	c := make([]byte, len(b))
	copy(c, b)
	return c
}

func copyInt(v int64) any {
	if v >= 0 {
		return uint64(v)
	}
	return v
}

// copyValue copies a value of Data. The types are the ones gears and codecs
// put there; named types and structs are left to CBOR.
func copyValue(v any, depth int) (any, bool) {
	if depth > copyMaxDepth {
		return nil, false
	}
	switch t := v.(type) {
	case nil:
		return nil, true
	case string:
		return t, utf8.ValidString(t)
	case bool:
		return t, true
	case []byte:
		if t == nil {
			return nil, true
		}
		return copyBytes(t), true
	case int:
		return copyInt(int64(t)), true
	case int8:
		return copyInt(int64(t)), true
	case int16:
		return copyInt(int64(t)), true
	case int32:
		return copyInt(int64(t)), true
	case int64:
		return copyInt(t), true
	case uint:
		return uint64(t), true
	case uint8:
		return uint64(t), true
	case uint16:
		return uint64(t), true
	case uint32:
		return uint64(t), true
	case uint64:
		return t, true
	case float32:
		return float64(t), true
	case float64:
		return t, true
	case []any:
		if t == nil {
			return nil, true
		}
		return copyList(t, depth)
	case []string:
		if t == nil {
			return nil, true
		}
		return copyList(t, depth)
	case []map[string]any:
		if t == nil {
			return nil, true
		}
		return copyList(t, depth)
	case map[string]any:
		if t == nil {
			return nil, true
		}
		return copyMap(t, depth)
	case map[string]string:
		if t == nil {
			return nil, true
		}
		return copyMap(t, depth)
	case map[any]any:
		if t == nil {
			return nil, true
		}
		return copyAnyMap(t, depth)
	default:
		return nil, false
	}
}

func copyList[T any](list []T, depth int) (any, bool) {
	if len(list) > copyMaxElements {
		return nil, false
	}
	out := make([]any, len(list))
	for i, v := range list {
		cv, ok := copyValue(v, depth+1)
		if !ok {
			return nil, false
		}
		out[i] = cv
	}
	return out, true
}

func copyMap[T any](m map[string]T, depth int) (any, bool) {
	if len(m) > copyMaxElements {
		return nil, false
	}
	out := make(map[any]any, len(m))
	for k, v := range m {
		cv, ok := copyValue(v, depth+1)
		if !ok || !utf8.ValidString(k) {
			return nil, false
		}
		out[k] = cv
	}
	return out, true
}

// copyAnyMap copies a map a decoder made. Its keys must be text: two numbers
// of different types can be one key once they are decoded.
func copyAnyMap(m map[any]any, depth int) (any, bool) {
	if len(m) > copyMaxElements {
		return nil, false
	}
	out := make(map[any]any, len(m))
	for k, v := range m {
		name, isText := k.(string)
		if !isText || !utf8.ValidString(name) {
			return nil, false
		}
		cv, ok := copyValue(v, depth+1)
		if !ok {
			return nil, false
		}
		out[name] = cv
	}
	return out, true
}
