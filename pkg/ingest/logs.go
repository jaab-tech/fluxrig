// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package ingest

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
)

// LogRecord is one log line decoded from a telemetry message. The sink stores
// it as one row of telemetry_logs; a live reader can show it without the
// store.
type LogRecord struct {
	// TimestampMicros is the time of the line in microseconds since the Unix
	// epoch. It is zero when the message carries no usable time.
	TimestampMicros int64
	EntityID        uuid.UUID
	EntityType      string
	EntityName      string
	TraceID         string
	SpanID          string
	Severity        string
	SourceFile      string
	SourceFunc      string
	SourceLine      int
	Body            string
	// Attributes holds only string keys, so it encodes to JSON.
	Attributes map[string]any
}

// IsLogType reports whether a telemetry message type carries log lines.
func IsLogType(msgType string) bool {
	switch msgType {
	case TypeLog, TypeLogJSON, TypeBatchLogs:
		return true
	}
	return false
}

// DecodeLogs returns the log lines in a telemetry message. The message type
// is in msg.Metadata["type"] and must be one that IsLogType accepts:
//
//   - TypeLog carries one line in msg.Data.
//   - TypeLogJSON carries one line as a JSON record in msg.Data["record"].
//   - TypeBatchLogs carries a list of lines in msg.Data["batch"].
//
// A TypeLogJSON record that does not decode gives no lines and no error. A
// batch that is not a list gives an error.
func DecodeLogs(msg *fluxmsg.FluxMsg) ([]LogRecord, error) {
	msgType := msg.Metadata["type"]
	var raw []map[string]any

	switch msgType {
	case TypeLog:
		raw = []map[string]any{msg.Data}
	case TypeLogJSON:
		var record map[string]any
		switch v := msg.Data["record"].(type) {
		case json.RawMessage:
			_ = json.Unmarshal(v, &record)
		case []byte:
			_ = json.Unmarshal(v, &record)
		case string:
			_ = json.Unmarshal([]byte(v), &record)
		case map[string]any:
			record = v
		case map[any]any:
			record = stringKeys(v)
		}
		if record != nil {
			raw = []map[string]any{record}
		}
	case TypeBatchLogs:
		batch, ok := msg.Data["batch"].([]any)
		if !ok {
			return nil, fmt.Errorf("invalid batch format for logs")
		}
		for _, item := range batch {
			switch l := item.(type) {
			case map[string]any:
				raw = append(raw, l)
			case map[any]any:
				raw = append(raw, stringKeys(l))
			}
		}
	default:
		return nil, fmt.Errorf("message type %q does not carry logs", msgType)
	}

	out := make([]LogRecord, 0, len(raw))
	for _, l := range raw {
		out = append(out, decodeLogRecord(l))
	}
	return out, nil
}

// stringKeys keeps the entries of m whose key is a string.
func stringKeys(m map[any]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		if ks, ok := k.(string); ok {
			out[ks] = v
		}
	}
	return out
}

// logReservedKeys are the top-level keys of a flat log line that are fields
// of LogRecord, not attributes.
var logReservedKeys = map[string]bool{
	"timestamp": true, "entity_id": true, "entity_type": true, "entity_name": true,
	"trace_id": true, "span_id": true, "severity": true, "body": true,
	"level": true, "msg": true, "time": true,
}

func decodeLogRecord(log map[string]any) LogRecord {
	log, _ = cleanMap(log).(map[string]any)

	str := func(k string) string { v, _ := log[k].(string); return v }

	rec := LogRecord{
		EntityID: logUUID(log["entity_id"]),
		TraceID:  str("trace_id"),
		SpanID:   str("span_id"),
		Severity: str("severity"),
		Body:     str("body"),
	}
	rec.EntityType, rec.EntityName, rec.SourceFile, rec.SourceFunc, rec.SourceLine =
		extractIdentityAndSource(str("entity_name"), log)
	if rec.Severity == "" {
		rec.Severity = str("level")
	}
	if rec.Body == "" {
		rec.Body = str("msg")
	}

	// A structured line carries its attributes as a map. A flat JSON line
	// carries them as the top-level keys that are not fields.
	attrs, ok := log["attributes"].(map[string]any)
	if !ok {
		attrs = make(map[string]any)
		for k, v := range log {
			if !logReservedKeys[k] {
				attrs[k] = v
			}
		}
	}
	rec.Attributes = attrs

	if ts := logUint(log["timestamp"]); ts != 0 {
		if ts > 1e17 { // Heuristic: it's nanoseconds
			//nolint:gosec // timestamp in micros fits in int64 until year 2262
			rec.TimestampMicros = int64(ts / 1000)
		} else {
			//nolint:gosec // timestamp in micros fits in int64
			rec.TimestampMicros = int64(ts)
		}
	} else if s, ok := log["time"].(string); ok {
		if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
			rec.TimestampMicros = t.UTC().UnixMicro()
		} else if t, err := time.Parse(time.RFC3339, s); err == nil {
			rec.TimestampMicros = t.UTC().UnixMicro()
		}
	}
	return rec
}

func logUint(v any) uint64 {
	switch v := v.(type) {
	case uint64:
		return v
	case float64:
		return uint64(v)
	case int64:
		if v < 0 {
			return 0
		}
		return uint64(v)
	case int:
		if v < 0 {
			return 0
		}
		return uint64(v)
	default:
		return 0
	}
}

func logUUID(v any) uuid.UUID {
	switch v := v.(type) {
	case uuid.UUID:
		return v
	case string:
		id, _ := uuid.Parse(v)
		return id
	case []byte:
		id, _ := uuid.FromBytes(v)
		return id
	default:
		return uuid.Nil
	}
}
