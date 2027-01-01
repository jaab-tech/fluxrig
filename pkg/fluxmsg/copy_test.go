// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package fluxmsg

import (
	"fmt"
	"math"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/fxamacker/cbor/v2"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func roundTrip(t testing.TB, m *FluxMsg) *FluxMsg {
	t.Helper()
	b, err := cbor.Marshal(m)
	require.NoError(t, err)
	var out FluxMsg
	require.NoError(t, cbor.Unmarshal(b, &out))
	return &out
}

// randomValue makes a value of each type the copy covers.
func randomValue(r *rand.Rand, depth int) any {
	n := 24
	if depth >= 4 {
		n = 18 // no more nesting
	}
	switch r.IntN(n) {
	case 0:
		return nil
	case 1:
		return r.IntN(2) == 0
	case 2:
		return int(r.Int64()) - math.MaxInt64/2
	case 3:
		return int8(r.IntN(256) - 128)
	case 4:
		return int16(r.IntN(65536) - 32768)
	case 5:
		return int32(r.Uint32())
	case 6:
		return int64(r.Uint64())
	case 7:
		return uint(r.Uint64())
	case 8:
		return uint8(r.IntN(256))
	case 9:
		return uint16(r.IntN(65536))
	case 10:
		return r.Uint32()
	case 11:
		return r.Uint64()
	case 12:
		return r.Float32()
	case 13:
		return r.NormFloat64()
	case 14:
		return []byte(nil)
	case 15:
		b := make([]byte, r.IntN(20))
		for i := range b {
			b[i] = byte(r.IntN(256))
		}
		return b
	case 16:
		return ""
	case 17:
		return fmt.Sprintf("café %d", r.IntN(1000))
	case 18:
		return []string{"a", fmt.Sprint(r.IntN(9))}[:r.IntN(3)]
	case 19:
		return map[string]string{"k": fmt.Sprint(r.IntN(9))}
	case 20:
		return []map[string]any{{"v": randomValue(r, depth+1)}, nil}
	case 21:
		list := make([]any, r.IntN(4))
		for i := range list {
			list[i] = randomValue(r, depth+1)
		}
		return list
	case 22:
		m := map[any]any{}
		for i := range r.IntN(4) {
			m[fmt.Sprint(i)] = randomValue(r, depth+1)
		}
		return m
	default:
		m := map[string]any{}
		for i := range r.IntN(4) {
			m[fmt.Sprint(i)] = randomValue(r, depth+1)
		}
		return m
	}
}

// The copy is what a CBOR encode and decode gives, value by value and type by
// type: a gear cannot tell whether a message came through memory or the bus.
func TestCopyAsDecoded_IsTheDecodedMessage(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for i := range 20000 {
		m := &FluxMsg{Flags: r.Uint32(), TSInit: int64(r.Uint64()), TraceID: "4bf92f3577b34da6a3ce929d0e0e4736"}
		m.FluxID, _ = uuid.NewV7()
		if r.IntN(10) > 0 {
			m.Metadata = map[string]string{"iso8583.mti": "0200", "n": fmt.Sprint(i)}
			m.Data = map[string]any{}
			for f := range r.IntN(6) {
				m.Data[fmt.Sprint(f)] = randomValue(r, 0)
			}
			m.RawPayload = []byte{1, 2, byte(i)}
			m.Path = make([]*Hop, 0, 2)
			for range r.IntN(3) {
				m.Path = append(m.Path, &Hop{GearID: uuid.New(), PortID: uuid.New(), TSNano: int64(i)})
			}
		}
		c, ok := m.CopyAsDecoded()
		require.True(t, ok, "%#v", m.Data)
		require.Equal(t, roundTrip(t, m), c)
	}
}

// The copy shares nothing with the message.
func TestCopyAsDecoded_SharesNothing(t *testing.T) {
	m := New()
	m.Metadata["a"] = "1"
	m.Data["bytes"] = []byte{1}
	m.Data["map"] = map[string]any{"list": []any{"x"}}
	m.RawPayload = []byte{1}
	m.Path = []*Hop{{TSNano: 1}}
	c, ok := m.CopyAsDecoded()
	require.True(t, ok)

	m.Metadata["a"] = "2"
	m.Data["bytes"].([]byte)[0] = 2
	m.Data["map"].(map[string]any)["list"].([]any)[0] = "y"
	m.RawPayload[0] = 2
	m.Path[0].TSNano = 2

	assert.Equal(t, "1", c.Metadata["a"])
	assert.Equal(t, []byte{1}, c.Data["bytes"])
	assert.Equal(t, map[any]any{"list": []any{"x"}}, c.Data["map"])
	assert.Equal(t, []byte{1}, c.RawPayload)
	assert.Equal(t, int64(1), c.Path[0].TSNano)
}

// What the copy does not cover is left to CBOR, which encodes it its own way
// or refuses it.
func TestCopyAsDecoded_LeavesTheRestToCBOR(t *testing.T) {
	type named string
	deep := any("x")
	for range copyMaxDepth + 2 {
		deep = []any{deep}
	}
	for name, v := range map[string]any{
		"a type with an encoding": uuid.New(),
		"a time":                  time.Now(),
		"a named type":            named("x"),
		"a struct":                struct{ A int }{1},
		"text that is not UTF-8":  "\xff",
		"a key that is a number":  map[any]any{1: "x"},
		"too deep":                deep,
	} {
		m := New()
		m.Data["v"] = v
		_, ok := m.CopyAsDecoded()
		assert.False(t, ok, name)
	}
}

func benchMessage() *FluxMsg {
	m := New()
	m.FluxID, _ = uuid.NewV7()
	m.TraceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	for _, k := range []string{"iso8583.mti", "conn.id", "conn.remote", "spec.name", "spec.version"} {
		m.Metadata[k] = "0200"
	}
	fields := map[any]any{}
	for _, f := range []string{"2", "3", "4", "7", "11", "41", "39"} {
		fields[f] = "000000100000"
	}
	m.Data["iso8583"] = map[any]any{"field": fields}
	m.RawPayload = make([]byte, 120)
	for range 4 {
		m.Path = append(m.Path, &Hop{GearID: uuid.New(), PortID: uuid.New(), TSNano: 1})
	}
	return m
}

func BenchmarkHop(b *testing.B) {
	m := benchMessage()
	b.Run("cbor", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = roundTrip(b, m)
		}
	})
	b.Run("copy", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, ok := m.CopyAsDecoded(); !ok {
				b.Fatal("not copied")
			}
		}
	})
}
