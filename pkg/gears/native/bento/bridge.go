// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package bento

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/warpstreamlabs/bento/public/service"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
)

// normalizeMap recursively converts map[any]any (from a CBOR round trip) into
// map[string]any so Bento's structured handling recognizes nested objects.
// Non-string keys are rendered with a plain string form; scalars pass through.
// metaRawPayload carries a FluxMsg's wire bytes through a Bento pipeline, which
// has no place of its own for them.
const metaRawPayload = "__flux_raw_payload"

func normalizeMap(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = normalizeValue(v)
	}
	return out
}

func normalizeValue(v any) any {
	switch t := v.(type) {
	case map[string]any:
		return normalizeMap(t)
	case map[any]any:
		out := make(map[string]any, len(t))
		for k, val := range t {
			ks, ok := k.(string)
			if !ok {
				ks = fmtKey(k)
			}
			out[ks] = normalizeValue(val)
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, val := range t {
			out[i] = normalizeValue(val)
		}
		return out
	case json.Number:
		return numberValue(t)
	default:
		return v
	}
}

// numberValue turns a JSON number into a Go number. Bento parses JSON numbers
// as json.Number, which is a string type, and CBOR would encode it as a text
// string: the next gear would read "1234" where the sender wrote 1234. A whole
// number becomes an int64 and any other number a float64. A whole number too
// large for an int64 stays a string, because a float64 would round it silently.
func numberValue(n json.Number) any {
	if i, err := n.Int64(); err == nil {
		return i
	}
	if !strings.ContainsAny(n.String(), ".eE") {
		return n.String()
	}
	if f, err := n.Float64(); err == nil {
		return f
	}
	return n.String()
}

func fmtKey(k any) string {
	if s, ok := k.(string); ok {
		return s
	}
	return fmt.Sprintf("%v", k)
}

// ToBentoMessage converts a FluxMsg to a Bento Service Message.
func ToBentoMessage(fm *fluxmsg.FluxMsg) *service.Message {
	// Create new Bento message
	// Default to the Raw payload if Data is empty, otherwise use Data.
	var m *service.Message
	if len(fm.Data) > 0 {
		m = service.NewMessage(nil)
		// Normalize map[any]any (produced by a CBOR round trip over the bus)
		// to map[string]any so Bento treats nested fields as objects; without
		// this, a Bloblang mapping sees `this.iso8583` as a non-object.
		m.SetStructured(normalizeMap(fm.Data))
		// Carry the wire bytes across as metadata when the message has both.
		// Bento works on the structured view, so a gear that only reads fields
		// would otherwise drop the payload it never touched, and a downstream
		// io gear relaying a message verbatim would have nothing to write.
		if len(fm.RawPayload) > 0 {
			m.MetaSet(metaRawPayload, base64.StdEncoding.EncodeToString(fm.RawPayload))
		}
	} else {
		m = service.NewMessage(fm.RawPayload)
	}

	// Map Metadata
	for k, v := range fm.Metadata {
		m.MetaSet(k, v)
	}

	// Bridge Critical Identity Fields to Metadata
	m.MetaSet("flux_id", fm.FluxID.String())
	m.MetaSet("trace_id", fm.TraceID)
	if fm.RefFluxID != uuid.Nil {
		m.MetaSet("ref_flux_id", fm.RefFluxID.String())
	}

	// NEW: Preserve Path for Telemetry Fidelity
	if len(fm.Path) > 0 {
		if pathBytes, err := json.Marshal(fm.Path); err == nil {
			m.MetaSet("flux_path", string(pathBytes))
		}
	}

	return m
}

// FromBentoMessage converts a Bento Service Message back to a FluxMsg.
// It attempts to preserve original identity if present in metadata.
func FromBentoMessage(bm *service.Message) (*fluxmsg.FluxMsg, error) {
	fm := fluxmsg.New()

	// 1. Recover Metadata & Identity
	_ = bm.MetaWalk(func(k, v string) error {
		switch k {
		case "flux_id":
			if id, err := uuid.Parse(v); err == nil {
				fm.FluxID = id
			}
		case "trace_id":
			fm.TraceID = v
		case "ref_flux_id":
			if id, err := uuid.Parse(v); err == nil {
				fm.RefFluxID = id
			}
		case "flux_path":
			var path []*fluxmsg.Hop
			if err := json.Unmarshal([]byte(v), &path); err == nil {
				fm.Path = path
			}
		default:
			fm.Metadata[k] = v
		}
		return nil
	})

	// Recover the wire bytes stashed on the way in, and keep the carrier out of
	// the message's own metadata: it is a bridge detail, not a message field.
	if enc, ok := bm.MetaGet(metaRawPayload); ok {
		if raw, decErr := base64.StdEncoding.DecodeString(enc); decErr == nil {
			fm.RawPayload = raw
		}
		delete(fm.Metadata, metaRawPayload)
	}

	// 2. Recover Data (Payload)
	// Try structured first
	dataPart, err := bm.AsStructured()
	if err == nil {
		// If it's a map, assign to Data
		if asMap, ok := dataPart.(map[string]any); ok {
			fm.Data = normalizeMap(asMap)
		} else {
			// If it's a list or scalar, we put it in a wrapped key or rely on Raw
			bytes, _ := bm.AsBytes()
			fm.RawPayload = bytes
		}
	} else {
		// Fallback to Raw Bytes
		bytes, _ := bm.AsBytes()
		fm.RawPayload = bytes
	}

	// Explicitly set RawPayload if Data is present too, for consistency?
	if len(fm.Data) == 0 && len(fm.RawPayload) == 0 {
		bytes, _ := bm.AsBytes()
		fm.RawPayload = bytes
	}

	return fm, nil
}
