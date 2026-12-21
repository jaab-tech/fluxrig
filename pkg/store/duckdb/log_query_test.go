// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package duckdb

import (
	"context"
	"encoding/hex"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/jaab-tech/fluxrig/pkg/registry"
)

const queryMsgID = "01a2850b-afc7-71d7-9b90-aeb95c801409"

// queryStore holds six lines, one minute apart, the newest first.
func queryStore(t *testing.T) *Store {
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
	for i, l := range []struct {
		entity, severity, body, attrs, trace string
	}{
		{"decode-request", "INFO", "Codec message processed", `{"flux_id":"0x` + hex.EncodeToString([]byte(queryMsgID)) + `","mti":"0200"}`, ""},
		{"send-request", "WARN", "dial failed", `{"error":"dial tcp 127.0.0.1:18583: connect: connection refused","flux.name":"send-request"}`, ""},
		{"public-source", "ERROR", "fetch failed", `{"url":"https://mempool.space/api/mempool/recent"}`, "trace-1"},
		{"decode-reply", "INFO", "Codec message processed", `{"flux_id":"` + queryMsgID + `","mti":"0210"}`, "trace-1"},
		{"mixer-showcase", "warning", "100% of the cap", `{"note":"under_score"}`, ""},
		{"rack-showcase", "DEBUG", "wired", `{}`, ""},
	} {
		var trace any
		if l.trace != "" {
			trace = l.trace
		}
		if _, err := s.db.Exec(`INSERT INTO telemetry_logs (timestamp, entity_id, entity_name, severity, body, attributes, trace_id) VALUES (?, ?, ?, ?, ?, ?, ?)`,
			now.Add(-time.Duration(i+1)*time.Minute), uuid.New(), l.entity, l.severity, l.body, l.attrs, trace); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

func entities(logs []registry.LogEntry) []string {
	out := make([]string, len(logs))
	for i, l := range logs {
		out[i] = l.EntityName
	}
	return out
}

func sameList(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

// Each filter keeps the lines it names, and filters combine.
func TestQueryLogs_Filters(t *testing.T) {
	s := queryStore(t)
	ctx := context.Background()
	for name, c := range map[string]struct {
		q    registry.LogQuery
		want []string
	}{
		"several sources":        {registry.LogQuery{Entities: []string{"decode-reply", "rack-showcase"}}, []string{"decode-reply", "rack-showcase"}},
		"exact levels":           {registry.LogQuery{Levels: []string{"error", "debug"}}, []string{"public-source", "rack-showcase"}},
		"WARN takes WARNING":     {registry.LogQuery{Levels: []string{"WARN"}}, []string{"send-request", "mixer-showcase"}},
		"text in the body":       {registry.LogQuery{Text: "codec MESSAGE"}, []string{"decode-request", "decode-reply"}},
		"text in an attribute":   {registry.LogQuery{Text: "mempool.space"}, []string{"public-source"}},
		"text is literal":        {registry.LogQuery{Text: "100%"}, []string{"mixer-showcase"}},
		"underscore is literal":  {registry.LogQuery{Text: "under_s"}, []string{"mixer-showcase"}},
		"attribute contains":     {registry.LogQuery{Attrs: []registry.AttrMatch{{Key: "error", Value: "CONNECTION refused"}}}, []string{"send-request"}},
		"dotted attribute key":   {registry.LogQuery{Attrs: []registry.AttrMatch{{Key: "flux.name", Value: "send"}}}, []string{"send-request"}},
		"message id, both forms": {registry.LogQuery{MessageID: queryMsgID}, []string{"decode-request", "decode-reply"}},
		"trace id":               {registry.LogQuery{TraceID: "trace-1"}, []string{"public-source", "decode-reply"}},
		"filters combine":        {registry.LogQuery{TraceID: "trace-1", Levels: []string{"INFO"}}, []string{"decode-reply"}},
		"name and list narrow":   {registry.LogQuery{EntityName: "decode-reply", Entities: []string{"decode-reply", "rack-showcase"}}, []string{"decode-reply"}},
	} {
		c.q.Limit = 100
		logs, err := s.QueryLogs(ctx, c.q)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got := entities(logs); !sameList(got, c.want) {
			t.Errorf("%s: %v, want %v", name, got, c.want)
		}
	}
}

// The orders, and a page of the order.
func TestQueryLogs_OrderAndPage(t *testing.T) {
	s := queryStore(t)
	ctx := context.Background()
	for order, want := range map[string][]string{
		"":       {"decode-request", "send-request", "public-source", "decode-reply", "mixer-showcase", "rack-showcase"},
		"oldest": {"rack-showcase", "mixer-showcase", "decode-reply", "public-source", "send-request", "decode-request"},
		"source": {"decode-reply", "decode-request", "mixer-showcase", "public-source", "rack-showcase", "send-request"},
		"level":  {"public-source", "send-request", "mixer-showcase", "decode-request", "decode-reply", "rack-showcase"},
	} {
		logs, err := s.QueryLogs(ctx, registry.LogQuery{Limit: 100, Order: order})
		if err != nil {
			t.Fatalf("order %q: %v", order, err)
		}
		if got := entities(logs); !sameList(got, want) {
			t.Errorf("order %q: %v, want %v", order, got, want)
		}
	}
	page, err := s.QueryLogs(ctx, registry.LogQuery{Limit: 2, Offset: 2})
	if err != nil {
		t.Fatal(err)
	}
	if got := entities(page); !sameList(got, []string{"public-source", "decode-reply"}) {
		t.Errorf("second page of two: %v", got)
	}
}

// A query that cannot be read is refused as such.
func TestQueryLogs_RefusesBadQueries(t *testing.T) {
	s := queryStore(t)
	ctx := context.Background()
	for name, q := range map[string]registry.LogQuery{
		"order":     {Order: "random"},
		"offset":    {Offset: -1},
		"attribute": {Attrs: []registry.AttrMatch{{Value: "x"}}},
	} {
		q.Limit = 10
		if _, err := s.QueryLogs(ctx, q); !errors.Is(err, registry.ErrBadLogQuery) {
			t.Errorf("%s: err = %v, want ErrBadLogQuery", name, err)
		}
	}
	if _, err := s.QueryLogs(ctx, registry.LogQuery{Limit: 10, Levels: []string{"loud"}}); !errors.Is(err, registry.ErrUnknownLevel) {
		t.Errorf("an unknown level: err = %v, want ErrUnknownLevel", err)
	}
}

// The counts follow the same filters, so a page count and the level counts
// agree with the lines.
func TestLogStats_FollowTheFilters(t *testing.T) {
	s := queryStore(t)
	counts, err := s.LogStats(context.Background(), registry.LogQuery{TraceID: "trace-1", Order: "level", Offset: 5, Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	var total int64
	for _, c := range counts {
		total += c.Count
	}
	if total != 2 {
		t.Errorf("counts of trace-1 = %d (%v), want 2: order, offset and limit must not apply", total, counts)
	}
}
