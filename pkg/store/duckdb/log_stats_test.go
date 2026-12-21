// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package duckdb

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/jaab-tech/fluxrig/pkg/registry"
)

func logStore(t *testing.T) *Store {
	t.Helper()
	s, err := NewStore(slog.Default(), ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if err := s.Migrate(context.Background()); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	for _, l := range []struct {
		entity, severity string
		age              time.Duration
	}{
		{"issuer", "INFO", time.Minute},
		{"issuer", "WARN", time.Minute},
		{"issuer", "ERROR", time.Minute},
		{"issuer", "error", 2 * time.Minute},
		{"scheme", "DEBUG", time.Minute},
		{"scheme", "TRACE", time.Minute},
		{"scheme", "INFO", 3 * time.Hour},
	} {
		if _, err := s.db.Exec(`INSERT INTO telemetry_logs (timestamp, entity_id, entity_name, severity, body, attributes) VALUES (?, ?, ?, ?, 'x', '{}')`,
			now.Add(-l.age), uuid.New(), l.entity, l.severity); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

// A minimum level keeps that level and every level above it.
func TestQueryLogs_MinLevelIsAMinimum(t *testing.T) {
	s := logStore(t)
	ctx := context.Background()
	for level, want := range map[string]int{"error": 2, "WARN": 3, "info": 5, "debug": 6, "TRACE": 7} {
		logs, err := s.QueryLogs(ctx, registry.LogQuery{Limit: 100, MinLevel: level})
		if err != nil {
			t.Fatal(err)
		}
		if len(logs) != want {
			t.Errorf("min level %s: %d logs, want %d", level, len(logs), want)
		}
	}
	if _, err := s.QueryLogs(ctx, registry.LogQuery{Limit: 100, MinLevel: "loud"}); !errors.Is(err, registry.ErrUnknownLevel) {
		t.Errorf("an unknown level: err = %v, want ErrUnknownLevel", err)
	}
}

// The counts cover the window, by entity and by severity in upper case.
func TestLogStats_CountsTheWindow(t *testing.T) {
	s := logStore(t)
	counts, err := s.LogStats(context.Background(), registry.LogQuery{Since: time.Now().Add(-time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]int64{}
	for _, c := range counts {
		got[c.EntityName+"/"+c.Severity] = c.Count
	}
	want := map[string]int64{"issuer/INFO": 1, "issuer/WARN": 1, "issuer/ERROR": 2, "scheme/DEBUG": 1, "scheme/TRACE": 1}
	if len(got) != len(want) {
		t.Fatalf("counts = %v, want %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %d, want %d (all: %v)", k, got[k], v, got)
		}
	}

	counts, err = s.LogStats(context.Background(), registry.LogQuery{EntityName: "issuer", MinLevel: "warn", Since: time.Now().Add(-time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	var total int64
	for _, c := range counts {
		total += c.Count
	}
	if total != 3 {
		t.Errorf("issuer at WARN or above: %d, want 3 (%v)", total, counts)
	}
}
