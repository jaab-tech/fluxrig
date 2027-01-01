// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package duckdb

import (
	"context"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
)

// BenchmarkAppendRows measures appending rows with entity IDs, the path the
// telemetry sink uses on every group commit.
func BenchmarkAppendRows(b *testing.B) {
	s, err := NewStore(slog.Default(), ":memory:")
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	ctx := context.Background()
	if err = s.Migrate(ctx); err != nil {
		b.Fatal(err)
	}
	conn, err := s.DB().Conn(ctx)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	cols := []string{"timestamp", "entity_id", "entity_name", "severity", "body", "attributes"}
	for _, n := range []int{50, 500, 2000} {
		rows := make([][]any, n)
		for i := range rows {
			rows[i] = []any{time.Now(), uuid.New(), "rack-name", "INFO", fmt.Sprintf("body message %d", i), `{"k":"v"}`}
		}
		b.Run(fmt.Sprintf("rows=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := AppendRows(conn, "telemetry_logs", cols, rows); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
