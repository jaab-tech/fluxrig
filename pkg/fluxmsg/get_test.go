// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package fluxmsg

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// getBySplit is Get as it was written first, the reference of the test below.
func (m *FluxMsg) getBySplit(key string) (any, bool) {
	parts := strings.Split(key, ".")
	var current any = m.Data

	for i := 0; i < len(parts)-1; i++ {
		part := parts[i]
		switch v := current.(type) {
		case map[string]any:
			next, ok := v[part]
			if !ok {
				return nil, false
			}
			switch next.(type) {
			case map[string]any, map[any]any:
				current = next
			default:
				return nil, false
			}
		case map[any]any:
			next, ok := v[part]
			if !ok {
				return nil, false
			}
			switch next.(type) {
			case map[string]any, map[any]any:
				current = next
			default:
				return nil, false
			}
		default:
			return nil, false
		}
	}

	part := parts[len(parts)-1]
	switch v := current.(type) {
	case map[string]any:
		val, ok := v[part]
		return val, ok
	case map[any]any:
		val, ok := v[part]
		return val, ok
	}

	return nil, false
}

func TestGet_FollowsThePath(t *testing.T) {
	m := New()
	m.Data["plain"] = "x"
	m.Data["nil"] = nil
	m.Data[""] = "empty key"
	m.Data["a.b"] = "a key with a dot"
	m.Data["iso8583"] = map[any]any{"field": map[string]any{"2": "4111", "55": map[any]any{"9F02": "1"}, "nil": nil, "": "e"}, "text": "t"}
	for _, key := range []string{
		"plain", "plain.x", "nil", "nil.x", "", ".", "..", "a.b", "missing", "missing.x", "iso8583", "iso8583.", "iso8583.field",
		"iso8583.field.2", "iso8583.field.2.1", "iso8583.field.3", "iso8583.field.55.9F02", "iso8583.field.55.9F03",
		"iso8583.field.nil", "iso8583.field.nil.x", "iso8583.field.", "iso8583.text.x", "iso8583..2",
	} {
		wantVal, wantOK := m.getBySplit(key)
		val, ok := m.Get(key)
		assert.Equal(t, wantOK, ok, key)
		assert.Equal(t, wantVal, val, key)
	}
	assert.Zero(t, testing.AllocsPerRun(100, func() { _, _ = m.Get("iso8583.field.55.9F02") }))

	_, ok := (&FluxMsg{}).Get("a.b")
	assert.False(t, ok, "a message without data")
}
