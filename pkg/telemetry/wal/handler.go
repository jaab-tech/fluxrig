// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package wal

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/idgen"
)

// Handler implements slog.Handler to write logs to the Binary WAL.
type Handler struct {
	writer      *WAL
	gen         *idgen.IDGenerator
	opts        slog.HandlerOptions
	preAttrs    []slog.Attr
	groupPrefix string
	entityID    uuid.UUID
	entityName  string
	component   string
}

// NewHandler creates a new WAL Handler.
func NewHandler(w *WAL, gen *idgen.IDGenerator, entityID uuid.UUID, entityName string, component string, opts *slog.HandlerOptions) *Handler {
	if opts == nil {
		opts = &slog.HandlerOptions{}
	}
	return &Handler{
		writer:     w,
		gen:        gen,
		opts:       *opts,
		entityID:   entityID,
		entityName: entityName,
		component:  component,
	}
}

func (h *Handler) Enabled(ctx context.Context, level slog.Level) bool {
	minLevel := slog.LevelInfo
	if h.opts.Level != nil {
		minLevel = h.opts.Level.Level()
	}
	return level >= minLevel
}

func (h *Handler) Handle(ctx context.Context, r slog.Record) error {
	// Construct attributes map
	attrs := make(map[string]any)

	// Add pre-formatted attributes
	for _, a := range h.preAttrs {
		addAttr(attrs, "", a)
	}

	// Add record level attributes, under the group of the handler
	r.Attrs(func(a slog.Attr) bool {
		addAttr(attrs, h.groupPrefix, a)
		return true
	})

	// Inject Component Identity (flux.type) if not present in attributes
	// We use "flux.type" to match new Sink logic
	if _, ok := attrs["flux.type"]; !ok && h.component != "" {
		attrs["flux.type"] = h.component
	}

	// Dynamic Identity Overrides (New: respect component/name from attributes)
	eType := h.component
	if t, ok := attrs["flux.type"].(string); ok && t != "" {
		eType = t
	}
	eName := h.entityName
	if n, ok := attrs["flux.name"].(string); ok && n != "" {
		eName = n
	}

	// Construct FluxMsg Payload
	payload := map[string]any{
		"type":        "log",
		"timestamp":   r.Time.UTC().UnixMicro(),
		"severity":    r.Level.String(),
		"body":        r.Message,
		"entity_id":   h.entityID,
		"entity_name": eName,
		"entity_type": eType,
		"attributes":  attrs,
	}

	// Create FluxMsg Envelope
	msg := fluxmsg.New()
	if h.gen != nil {
		id, _ := h.gen.NextFluxID()
		msg.FluxID = id
	}
	msg.Data = payload // payload is "record" or flattened?
	// LogExporter put it in a batch array.
	// Write INDIVIDUAL records to WAL (Binary Sync)
	// FluxMsg type "telemetry.log" (CBOR) is handled by sink

	msg.Metadata["type"] = "telemetry.log" // New type for Individual CBOR Log
	msg.Metadata["scope"] = "telemetry"

	// Write to WAL
	// Note: Writer handles concurrency lock, but Handler.Handle might be called concurrently.
	// Writer is thread-safe.
	return h.writer.Write(msg)
}

// addAttr adds one attribute under prefix, as a value that encodes: an error
// as its text, a group as its attributes with dotted keys, and a LogValuer as
// the value it resolves to. An error stored as itself encodes as an empty map,
// and the line loses its cause.
func addAttr(attrs map[string]any, prefix string, a slog.Attr) {
	v := a.Value.Resolve()
	if v.Kind() == slog.KindGroup {
		group := v.Group()
		if a.Key != "" {
			prefix += a.Key + "."
		}
		for _, g := range group {
			addAttr(attrs, prefix, g)
		}
		return
	}
	if a.Key == "" {
		return
	}
	attrs[prefix+a.Key] = attrValue(v)
}

// attrValue is the value of a resolved attribute that is not a group.
func attrValue(v slog.Value) any {
	switch v.Kind() {
	case slog.KindAny:
		switch x := v.Any().(type) {
		case nil:
			return nil
		case error:
			return x.Error()
		case fmt.Stringer:
			return x.String()
		}
		return v.Any()
	case slog.KindDuration:
		return v.Duration().String()
	case slog.KindTime:
		return v.Time().UTC().Format(time.RFC3339Nano)
	default:
		return v.Any()
	}
}

func (h *Handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	// Clone and append
	h2 := *h
	h2.preAttrs = append(h.preAttrs[:len(h.preAttrs):len(h.preAttrs)], attrs...)
	return &h2
}

func (h *Handler) WithGroup(name string) slog.Handler {
	// Simplified group support (prefix keys?)
	// Proper implementation requires complex state.
	// For now, minimal support.
	h2 := *h
	h2.groupPrefix += name + "."
	return &h2
}
