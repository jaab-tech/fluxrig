// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/config"
	"github.com/jaab-tech/fluxrig/pkg/registry"
)

func logQueryServer(fn func(context.Context, registry.LogQuery) ([]registry.LogEntry, error)) *Server {
	cfg := &config.MixerConfig{}
	cfg.API.AuthToken = uploadToken
	return &Server{cfg: cfg, reg: &MockRegistry{QueryLogsFunc: fn}}
}

// Every filter of the log list reaches the store: several sources, exact
// levels, the text, the ids, the attributes, the order and the page.
func TestQueryLogs_PassesEveryFilter(t *testing.T) {
	var asked registry.LogQuery
	s := logQueryServer(func(_ context.Context, q registry.LogQuery) ([]registry.LogEntry, error) {
		asked = q
		return nil, nil
	})

	rec := statsGet(t, s, "/api/v1/telemetry/logs?entity=issuer&entity=acquirer&level=ERROR&level=WARN"+
		"&q=timeout&message_id=0192&trace_id=abc&attr=gear%3Dcodec&attr=mti%3D0200"+
		"&order=oldest&offset=100&limit=50")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Empty(t, asked.EntityName)
	require.Equal(t, []string{"issuer", "acquirer"}, asked.Entities)
	require.Equal(t, []string{"ERROR", "WARN"}, asked.Levels)
	require.Equal(t, "timeout", asked.Text)
	require.Equal(t, "0192", asked.MessageID)
	require.Equal(t, "abc", asked.TraceID)
	require.Equal(t, []registry.AttrMatch{{Key: "gear", Value: "codec"}, {Key: "mti", Value: "0200"}}, asked.Attrs)
	require.Equal(t, registry.LogOrderOldest, asked.Order)
	require.Equal(t, 100, asked.Offset)
	require.Equal(t, 50, asked.Limit)
}

// One source stays the single-entity filter older clients already send.
func TestQueryLogs_OneSourceIsTheEntityFilter(t *testing.T) {
	var asked registry.LogQuery
	s := logQueryServer(func(_ context.Context, q registry.LogQuery) ([]registry.LogEntry, error) {
		asked = q
		return nil, nil
	})
	rec := statsGet(t, s, "/api/v1/telemetry/logs?entity=issuer")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, "issuer", asked.EntityName)
	require.Nil(t, asked.Entities)
}

// A filter that cannot be read is refused, on the list and on the counts.
func TestQueryLogs_RefusesBadFilters(t *testing.T) {
	s := logQueryServer(func(_ context.Context, q registry.LogQuery) ([]registry.LogEntry, error) {
		if q.Order == "sideways" {
			return nil, registry.ErrBadLogQuery
		}
		return nil, nil
	})
	s.reg.(*MockRegistry).LogStatsFunc = func(context.Context, registry.LogQuery) ([]registry.LogCount, error) {
		return nil, nil
	}
	for _, path := range []string{
		"/api/v1/telemetry/logs?attr=gear",
		"/api/v1/telemetry/logs?attr=%3Dcodec",
		"/api/v1/telemetry/logs?offset=-1",
		"/api/v1/telemetry/logs?offset=ten",
		"/api/v1/telemetry/logs?order=sideways",
		"/api/v1/telemetry/logs/stats?attr=gear",
	} {
		rec := statsGet(t, s, path)
		require.Equal(t, http.StatusBadRequest, rec.Code, path)
	}
}
