// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package transport

import (
	"bufio"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"
)

// OTLPClient builds the HTTP client and the headers of an OTLP exporter from a
// CA file and a headers file, either of which may be empty.
func OTLPClient(caFile, headersFile string, timeout time.Duration) (*http.Client, http.Header, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	if caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return nil, nil, fmt.Errorf("ingest: otlp ca file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, nil, fmt.Errorf("ingest: otlp ca file %s holds no certificate", caFile)
		}
		transport.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	}
	headers := http.Header{}
	if headersFile != "" {
		f, err := os.Open(headersFile)
		if err != nil {
			return nil, nil, fmt.Errorf("ingest: otlp headers file: %w", err)
		}
		defer func() { _ = f.Close() }()
		sc := bufio.NewScanner(f)
		for sc.Scan() {
			line := strings.TrimSpace(sc.Text())
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			name, value, ok := strings.Cut(line, ":")
			if !ok {
				return nil, nil, fmt.Errorf("ingest: otlp headers file: %q is not Name: value", line)
			}
			headers.Add(strings.TrimSpace(name), strings.TrimSpace(value))
		}
		if err = sc.Err(); err != nil {
			return nil, nil, err
		}
	}
	return &http.Client{Transport: transport, Timeout: timeout}, headers, nil
}
