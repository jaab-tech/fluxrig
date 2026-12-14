// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package record

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/jaab-tech/fluxrig/pkg/ingest/transport"
)

// OTLPSink sends one seal per OTLP log request. A collector may take a request
// and lose its response, so it can receive the same seal again on retry. The
// index and hash in the attributes let the receiver deduplicate it.
type OTLPSink struct {
	Endpoint string
	Client   *http.Client
	Headers  http.Header
}

// NewOTLPSink uses the same CA, headers and client timeout settings as the
// telemetry committer. It sends one seal as one OTLP log record.
func NewOTLPSink(endpoint, caFile, headersFile string, timeout time.Duration) (*OTLPSink, error) {
	client, headers, err := transport.OTLPClient(caFile, headersFile, timeout)
	if err != nil {
		return nil, err
	}
	return &OTLPSink{Endpoint: endpoint, Client: client, Headers: headers}, nil
}

// PutSeal implements Sink. The seal JSON is the body attribute. It stays
// byte-for-byte verifiable after the collector stores that attribute.
func (s OTLPSink) PutSeal(ctx context.Context, seal Seal, data []byte) error {
	if s.Endpoint == "" || s.Client == nil {
		return fmt.Errorf("record: OTLP sink needs an endpoint and HTTP client")
	}
	body := map[string]any{
		"resourceLogs": []any{map[string]any{
			"resource": map[string]any{"attributes": []any{
				map[string]any{"key": "service.name", "value": map[string]any{"stringValue": "fluxrig-mixer"}},
			}},
			"scopeLogs": []any{map[string]any{
				"scope": map[string]any{"name": "fluxrig/record"},
				"logRecords": []any{map[string]any{
					"timeUnixNano": fmt.Sprintf("%d", seal.SealedAt.UnixNano()),
					"body":         map[string]any{"stringValue": string(data)},
					"attributes": []any{
						map[string]any{"key": "record.seal.index", "value": map[string]any{"intValue": fmt.Sprintf("%d", seal.Index)}},
						map[string]any{"key": "record.seal.hash", "value": map[string]any{"stringValue": seal.Hash}},
						map[string]any{"key": "record.seal.first_seq", "value": map[string]any{"intValue": fmt.Sprintf("%d", seal.FirstSeq)}},
						map[string]any{"key": "record.seal.last_seq", "value": map[string]any{"intValue": fmt.Sprintf("%d", seal.LastSeq)}},
					},
				}},
			}},
		}},
	}
	b, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("record: encode OTLP seal: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimSuffix(s.Endpoint, "/")+"/v1/logs", bytes.NewReader(b))
	if err != nil {
		return fmt.Errorf("record: create OTLP request: %w", err)
	}
	for name, values := range s.Headers {
		for _, v := range values {
			req.Header.Add(name, v)
		}
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.Client.Do(req)
	if err != nil {
		return fmt.Errorf("record: send OTLP seal: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode/100 != 2 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("record: OTLP collector answered %s: %s", resp.Status, bytes.TrimSpace(msg))
	}
	return nil
}
