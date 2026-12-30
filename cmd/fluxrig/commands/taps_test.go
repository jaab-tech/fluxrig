// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package commands

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTapsStoragePrintsATable(t *testing.T) {
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/api/v1/taps/storage", r.URL.Path)
		_, _ = w.Write([]byte(`{"max_keep":"24h","max_rows":1000000,"ports":[{"rack":"rack-switch","gear":"encode-request","port":"out","files":3,"bytes":4096,"rows":60,"oldest":"2026-12-18T00:32:11Z","newest":"2026-12-18T00:32:23Z"}]}`))
	}))
	defer mock.Close()
	out, err := executeCommand(rootCmd, "taps", "storage", "--api-url", mock.URL)
	require.NoError(t, err)
	require.Contains(t, out, "Longest keep 24h")
	line := strings.Fields(strings.Split(strings.TrimSpace(out), "\n")[2])
	require.Equal(t, []string{"rack-switch", "encode-request", "out", "60", "3", "4096", "2026-12-18T00:32:11Z", "2026-12-18T00:32:23Z"}, line)
}

// A purge with no filter needs --all, a gear needs its Rack, a port its
// gear, and the filters go to the API as given.
func TestTapsPurgeSendsItsFilters(t *testing.T) {
	var got string
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, http.MethodDelete, r.Method)
		got = r.URL.RawQuery
		_, _ = w.Write([]byte(`{"rows":42}`))
	}))
	defer mock.Close()

	_, err := executeCommand(rootCmd, "taps", "purge", "--api-url", mock.URL)
	require.ErrorContains(t, err, "--all")
	_, err = executeCommand(rootCmd, "taps", "purge", "--api-url", mock.URL, "--gear", "enc")
	require.ErrorContains(t, err, "--rack")
	_, err = executeCommand(rootCmd, "taps", "purge", "--api-url", mock.URL, "--rack", "r", "--before", "yesterday")
	require.ErrorContains(t, err, "RFC 3339")

	out, err := executeCommand(rootCmd, "taps", "purge", "--api-url", mock.URL, "--rack", "rack-switch", "--gear", "enc", "--port", "out", "--before", "2026-12-18T00:00:00Z")
	require.NoError(t, err)
	require.Contains(t, out, "Removed 42 records.")
	require.Equal(t, "before=2026-12-18T00%3A00%3A00Z&gear=enc&port=out&rack=rack-switch", got)

	// The flags keep their values between calls: clear the gear explicitly.
	_, err = executeCommand(rootCmd, "taps", "purge", "--api-url", mock.URL, "--rack", "r", "--gear", "", "--port", "out")
	require.ErrorContains(t, err, "--gear")
}
