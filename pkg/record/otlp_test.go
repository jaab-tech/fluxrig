// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package record_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/record"
)

func TestOTLPSinkSendsASealToTheExternalCollector(t *testing.T) {
	var got map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/logs" || r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Authorization") != "token" {
			t.Errorf("unexpected request: path=%q content-type=%q authorization=%q", r.URL.Path, r.Header.Get("Content-Type"), r.Header.Get("Authorization"))
		}
		defer func() { _ = r.Body.Close() }()
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Errorf("decode OTLP body: %v", err)
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	sink, err := record.NewOTLPSink(srv.URL, "", "", time.Second)
	require.NoError(t, err)
	sink.Headers.Set("Authorization", "token")
	entry := record.Entry{Subject: "flux.record.mixer", Seq: 1, Time: time.Now().UTC(), Data: []byte(`{"action":"rack.approve"}`)}
	seal, err := record.BuildSeal(1, record.ZeroHash, []record.Entry{entry}, nil, 1, 1, key(t))
	require.NoError(t, err)
	data, err := seal.Marshal()
	require.NoError(t, err)
	require.NoError(t, sink.PutSeal(context.Background(), seal, data))

	resourceLogs, ok := got["resourceLogs"].([]any)
	require.True(t, ok)
	scopeLogs := resourceLogs[0].(map[string]any)["scopeLogs"].([]any)
	logRecords := scopeLogs[0].(map[string]any)["logRecords"].([]any)
	body := logRecords[0].(map[string]any)["body"].(map[string]any)["stringValue"].(string)
	require.Equal(t, string(data), body)
	attrs := logRecords[0].(map[string]any)["attributes"].([]any)
	require.NotEmpty(t, attrs)
}

func TestOTLPSinkReportsCollectorRefusal(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "denied", http.StatusForbidden)
	}))
	defer srv.Close()
	sink, err := record.NewOTLPSink(srv.URL, "", "", time.Second)
	require.NoError(t, err)
	seal, err := record.BuildSeal(1, record.ZeroHash, []record.Entry{{Seq: 1, Time: time.Now().UTC()}}, nil, 1, 1, key(t))
	require.NoError(t, err)
	data, _ := seal.Marshal()
	require.Error(t, sink.PutSeal(context.Background(), seal, data))
}
