// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/jaab-tech/fluxrig/pkg/bus"
	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
)

// Spans are by far the most telemetry a busy Rack sends, several for each
// message, and each commit of the store costs the same for one row as for
// thousands. So the spans of several telemetry messages are stored in one
// commit: the first one waits at most spanGroupWait, and a group of
// spanGroupRows is stored at once. A telemetry message is acknowledged only
// after its spans are stored. Logs and metrics are stored as they arrive:
// there are few, and somebody may be watching them.
const (
	spanGroupWait = 500 * time.Millisecond
	spanGroupRows = 8192
)

// spanGroup is the spans received and not stored yet, and the telemetry
// messages they came in.
type spanGroup struct {
	mu     sync.Mutex
	rows   [][]any
	msgs   []groupedMsg
	timer  *time.Timer
	closed bool
}

// groupedMsg is one telemetry message of a group: where its rows end, and
// what acknowledges it.
type groupedMsg struct {
	end    int
	settle func(error)
}

// handleSpans stores the spans of msg with those of the messages around it.
// Without a delivery to defer (the shared store has batches of its own), it
// stores them before it returns.
func (s *TelemetrySink) handleSpans(ctx context.Context, msg *fluxmsg.FluxMsg) error {
	rows, err := spanRows(msg)
	if err != nil {
		return err
	}
	settle, ok := bus.Defer(ctx)
	if !ok {
		return s.storeSpans(rows)
	}
	g := &s.spans
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		// Not acknowledged: the next start receives it again.
		return nil
	}
	g.rows = append(g.rows, rows...)
	g.msgs = append(g.msgs, groupedMsg{end: len(g.rows), settle: settle})
	if len(g.rows) >= spanGroupRows {
		// Stored by the handler itself, so the stream does not deliver
		// faster than the store takes.
		s.commitSpans()
	} else if g.timer == nil {
		g.timer = time.AfterFunc(spanGroupWait, func() {
			g.mu.Lock()
			defer g.mu.Unlock()
			s.commitSpans()
		})
	}
	return nil
}

// commitSpans stores the group and acknowledges its messages. The caller holds
// the group's lock.
func (s *TelemetrySink) commitSpans() {
	g := &s.spans
	if g.timer != nil {
		g.timer.Stop()
		g.timer = nil
	}
	if len(g.msgs) == 0 {
		return
	}
	rows, msgs := g.rows, g.msgs
	g.rows, g.msgs = nil, nil
	failed := s.insert(tableSpans, spanColumns, rows, func(i int) string { return rows[i][3].(string) })
	start := 0
	for _, m := range msgs {
		n := 0
		for i := start; i < m.end; i++ {
			if failed[i] {
				n++
			}
		}
		m.settle(deliverAgain(persistError("span", n, m.end-start)))
		start = m.end
	}
}

// closeSpans stores what is grouped and takes no more.
func (s *TelemetrySink) closeSpans() {
	s.spans.mu.Lock()
	defer s.spans.mu.Unlock()
	s.commitSpans()
	s.spans.closed = true
}

func (s *TelemetrySink) storeSpans(rows [][]any) error {
	failed := s.insert(tableSpans, spanColumns, rows, func(i int) string { return rows[i][3].(string) })
	return persistError("span", len(failed), len(rows))
}

// spanRows returns the rows of the spans in msg, one for each, in the order of
// spanColumns.
func spanRows(msg *fluxmsg.FluxMsg) ([][]any, error) {
	items := []any{msg.Data}
	if msg.Metadata["type"] != TypeSpan {
		batch, ok := msg.Data["batch"].([]any)
		if !ok {
			return nil, fmt.Errorf("invalid batch format for spans")
		}
		items = batch
	}
	rows := make([][]any, 0, len(items))
	for _, item := range items {
		var sp spanFields
		switch m := item.(type) {
		case map[string]any:
			for k, v := range m {
				sp.set(k, v)
			}
		case map[any]any: // what CBOR decodes a nested map to
			for k, v := range m {
				if name, ok := k.(string); ok {
					sp.set(name, v)
				}
			}
		default:
			continue
		}
		rows = append(rows, sp.row())
	}
	return rows, nil
}

// spanFields is one span as the exporter sends it.
type spanFields struct {
	traceID, spanID, parentID, name, entityName, kind, status string
	start, end                                                int64
	entityID                                                  uuid.UUID
	attributes                                                any
}

func (f *spanFields) set(key string, v any) {
	switch key {
	case "trace_id":
		f.traceID, _ = v.(string)
	case "span_id":
		f.spanID, _ = v.(string)
	case "parent_span_id":
		f.parentID, _ = v.(string)
	case "name":
		f.name, _ = v.(string)
	case "entity_name":
		f.entityName, _ = v.(string)
	case "kind":
		f.kind, _ = v.(string)
	case "status":
		f.status, _ = v.(string)
	case "start_time":
		f.start = spanMicros(v)
	case "end_time":
		f.end = spanMicros(v)
	case "entity_id":
		switch id := v.(type) {
		case uuid.UUID:
			f.entityID = id
		case string:
			f.entityID, _ = uuid.Parse(id)
		case []byte:
			f.entityID, _ = uuid.FromBytes(id)
		}
	case "attributes":
		f.attributes = v
	}
}

func (f *spanFields) row() []any {
	attributes, _ := json.Marshal(cleanMap(f.attributes))
	return []any{
		f.traceID, f.spanID, f.parentID, f.name,
		time.UnixMicro(f.start).UTC(), time.UnixMicro(f.end).UTC(),
		f.entityID, f.entityName, f.kind, f.status, string(attributes),
	}
}

// spanMicros reads the time of a span in microseconds since the epoch. A value
// too large for that is in nanoseconds.
func spanMicros(v any) int64 {
	var t int64
	switch n := v.(type) {
	case uint64:
		t = int64(min(n, math.MaxInt64))
	case int64:
		t = max(n, 0)
	case float64:
		t = int64(n)
	}
	if t > 1e17 {
		t /= 1000
	}
	return t
}
