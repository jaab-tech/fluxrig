// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package duckdb

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/jaab-tech/fluxrig/pkg/registry"
)

// One query reads several metrics. The limit applies to each name, so a
// metric with many points does not crowd out one with few. until bounds the
// window.
func TestQueryMetrics_SeveralNamesAndUntil(t *testing.T) {
	s := logStore(t)
	now := time.Now()
	for name, n := range map[string]int{"busy": 10, "quiet": 2, "other": 3} {
		for i := range n {
			if _, err := s.db.Exec(`INSERT INTO telemetry_metrics (timestamp, entity_id, entity_name, name, type, value, attributes) VALUES (?, ?, 'mixer', ?, 'gauge', ?, '{}')`,
				now.Add(-time.Duration(i+1)*time.Minute), uuid.New(), name, float64(i)); err != nil {
				t.Fatal(err)
			}
		}
	}
	ctx := context.Background()
	count := func(q registry.MetricQuery) map[string]int {
		t.Helper()
		got, err := s.QueryMetrics(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		c := map[string]int{}
		for _, m := range got {
			c[m.Name]++
		}
		return c
	}
	since := now.Add(-time.Hour)

	c := count(registry.MetricQuery{Names: []string{"busy", "quiet"}, Limit: 3, Since: since})
	if c["busy"] != 3 || c["quiet"] != 2 || c["other"] != 0 {
		t.Errorf("two names, limit 3: %v, want busy 3, quiet 2, other 0", c)
	}
	c = count(registry.MetricQuery{Name: "busy", Limit: 3, Since: since})
	if c["busy"] != 3 || len(c) != 1 {
		t.Errorf("one name, limit 3: %v, want busy 3", c)
	}
	c = count(registry.MetricQuery{Name: "busy", Names: []string{"busy"}, Limit: 100, Since: since, Until: now.Add(-150 * time.Second)})
	if c["busy"] != 8 {
		t.Errorf("until 2.5 minutes ago: %v, want busy 8", c)
	}
}
