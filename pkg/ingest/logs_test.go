// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package ingest

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
)

func logMessage(msgType string, data map[string]any) *fluxmsg.FluxMsg {
	m := fluxmsg.New()
	m.Metadata["type"] = msgType
	m.Data = data
	return m
}

func TestIsLogType(t *testing.T) {
	for _, typ := range []string{TypeLog, TypeLogJSON, TypeBatchLogs} {
		assert.True(t, IsLogType(typ), typ)
	}
	for _, typ := range []string{TypeMetric, TypeBatchMetrics, TypeSpan, TypeBatchSpans, ""} {
		assert.False(t, IsLogType(typ), typ)
	}
}

// A Rack ships one structured line per message, with the entity id as bytes
// and a nanosecond timestamp.
func TestDecodeLogsRackLine(t *testing.T) {
	id := uuid.New()
	ts := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	recs, err := DecodeLogs(logMessage(TypeLog, map[string]any{
		"timestamp":   uint64(ts.UnixNano()),
		"entity_id":   id[:],
		"entity_name": "rack-east",
		"severity":    "WARN",
		"body":        "slow issuer",
		"attributes": map[any]any{
			"component":          "rack",
			"code.file.path":     "pkg/rack/run.go",
			"code.function.name": "run",
			"code.line.number":   uint64(42),
			"flux.type":          "gear",
			"nested":             map[any]any{"k": "v"},
		},
	}))
	require.NoError(t, err)
	require.Len(t, recs, 1)
	r := recs[0]
	assert.Equal(t, ts.UnixMicro(), r.TimestampMicros)
	assert.Equal(t, id, r.EntityID)
	assert.Equal(t, "rack-east", r.EntityName)
	assert.Equal(t, "RACK", r.EntityType)
	assert.Equal(t, "WARN", r.Severity)
	assert.Equal(t, "slow issuer", r.Body)
	assert.Equal(t, "pkg/rack/run.go", r.SourceFile)
	assert.Equal(t, "run", r.SourceFunc)
	assert.Equal(t, 42, r.SourceLine)
	assert.Equal(t, "gear", r.Attributes["flux.type"])
	// Attributes must encode to JSON: nested maps get string keys.
	_, err = json.Marshal(r.Attributes)
	require.NoError(t, err)
}

// The Mixer ships a flat JSON record. Unknown top-level keys become
// attributes, level and msg fill severity and body, and time is RFC 3339.
func TestDecodeLogsMixerRecord(t *testing.T) {
	record := `{"time":"2026-12-15T10:00:00.123456Z","level":"INFO","msg":"scenario deployed","entity_name":"mixer","entity_type":"mixer","scenario":"payments"}`
	for name, v := range map[string]any{
		"string":     record,
		"bytes":      []byte(record),
		"raw":        json.RawMessage(record),
		"map":        map[string]any{"time": "2026-12-15T10:00:00.123456Z", "level": "INFO", "msg": "scenario deployed", "entity_name": "mixer", "entity_type": "mixer", "scenario": "payments"},
		"map of any": map[any]any{"time": "2026-12-15T10:00:00.123456Z", "level": "INFO", "msg": "scenario deployed", "entity_name": "mixer", "entity_type": "mixer", "scenario": "payments"},
	} {
		t.Run(name, func(t *testing.T) {
			recs, err := DecodeLogs(logMessage(TypeLogJSON, map[string]any{"record": v}))
			require.NoError(t, err)
			require.Len(t, recs, 1)
			r := recs[0]
			assert.Equal(t, time.Date(2026, 12, 15, 10, 0, 0, 123456000, time.UTC).UnixMicro(), r.TimestampMicros)
			assert.Equal(t, "INFO", r.Severity)
			assert.Equal(t, "scenario deployed", r.Body)
			assert.Equal(t, "MIXER", r.EntityType)
			assert.Equal(t, "mixer", r.EntityName)
			assert.Equal(t, map[string]any{"scenario": "payments"}, r.Attributes)
		})
	}
}

func TestDecodeLogsBadRecordGivesNoLines(t *testing.T) {
	recs, err := DecodeLogs(logMessage(TypeLogJSON, map[string]any{"record": "not json"}))
	require.NoError(t, err)
	assert.Empty(t, recs)
}

func TestDecodeLogsBatch(t *testing.T) {
	recs, err := DecodeLogs(logMessage(TypeBatchLogs, map[string]any{"batch": []any{
		map[string]any{"body": "one", "timestamp": uint64(1_700_000_000_000_000)},
		map[any]any{"body": "two"},
		"not a line",
	}}))
	require.NoError(t, err)
	require.Len(t, recs, 2)
	assert.Equal(t, "one", recs[0].Body)
	assert.Equal(t, int64(1_700_000_000_000_000), recs[0].TimestampMicros, "a microsecond timestamp stays as is")
	assert.Equal(t, "two", recs[1].Body)
	assert.Zero(t, recs[1].TimestampMicros)
	assert.Equal(t, "UNKNOWN", recs[1].EntityType)
}

func TestDecodeLogsErrors(t *testing.T) {
	_, err := DecodeLogs(logMessage(TypeBatchLogs, map[string]any{"batch": "x"}))
	require.Error(t, err)
	_, err = DecodeLogs(logMessage(TypeMetric, map[string]any{}))
	require.Error(t, err)
}

// The logger writes the current OpenTelemetry names for the code location.
// A flat record carries them at the top level, and the older names still
// decode.
func TestDecodeLogsCodeLocation(t *testing.T) {
	flat := `{"level":"INFO","msg":"m","code.file.path":"pkg/mixer/run.go","code.function.name":"Run","code.line.number":7}`
	recs, err := DecodeLogs(logMessage(TypeLogJSON, map[string]any{"record": flat}))
	require.NoError(t, err)
	require.Len(t, recs, 1)
	assert.Equal(t, "pkg/mixer/run.go", recs[0].SourceFile)
	assert.Equal(t, "Run", recs[0].SourceFunc)
	assert.Equal(t, 7, recs[0].SourceLine)

	recs, err = DecodeLogs(logMessage(TypeLog, map[string]any{"attributes": map[string]any{
		"code.filepath": "old.go", "code.function": "old", "code.lineno": float64(3),
	}}))
	require.NoError(t, err)
	require.Len(t, recs, 1)
	assert.Equal(t, "old.go", recs[0].SourceFile)
	assert.Equal(t, "old", recs[0].SourceFunc)
	assert.Equal(t, 3, recs[0].SourceLine)
}
