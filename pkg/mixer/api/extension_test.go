// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/config"
)

// An extension's routes sit beside the API, each behind its own check: a
// session route needs the cookie or the token, a public route needs nothing,
// and the extension reaches the API in process past its authentication.
func TestExtensionRoutesAndSessions(t *testing.T) {
	RegisterExtension("test", func(d ExtensionDeps) []Route {
		return []Route{
			{Pattern: "GET /ext-test/page", Auth: AuthNone, Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte("page"))
			})},
			{Pattern: "GET /ext-test/data", Auth: AuthSession, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				// The API in process answers without a token of its own.
				rec := httptest.NewRecorder()
				d.API.ServeHTTP(rec, httptest.NewRequest("GET", "/api/v1/health", nil).WithContext(r.Context()))
				w.WriteHeader(rec.Code)
			})},
		}
	})
	t.Cleanup(func() { extMu.Lock(); delete(extensions, "test"); extMu.Unlock() })

	cfg := &config.MixerConfig{API: config.ApiConfig{AuthToken: "real-token", SessionTTL: "1h"}}
	h := NewServer(&MockRegistry{}, nil, nil, nil, nil, uuid.Nil, uuid.Nil, cfg, nil, nil).Handler()
	do := func(method, path, body string, cookie *http.Cookie) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		if cookie != nil {
			req.AddCookie(cookie)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w
	}

	require.Equal(t, http.StatusOK, do("GET", "/ext-test/page", "", nil).Code, "a public route needs nothing")
	require.Equal(t, http.StatusUnauthorized, do("GET", "/ext-test/data", "", nil).Code, "a session route refuses a caller with no session")
	require.Equal(t, http.StatusUnauthorized, do("POST", "/api/v1/session", `{"token":"wrong"}`, nil).Code, "a wrong token makes no session")
	require.Equal(t, http.StatusUnauthorized, do("GET", "/api/v1/racks", "", nil).Code, "the API still needs its token")

	created := do("POST", "/api/v1/session", `{"token":"real-token"}`, nil)
	require.Equal(t, http.StatusNoContent, created.Code)
	cookies := created.Result().Cookies()
	require.Len(t, cookies, 1)
	require.True(t, cookies[0].HttpOnly, "the session cookie is not readable by scripts")
	require.Equal(t, http.SameSiteStrictMode, cookies[0].SameSite)

	require.NotEqual(t, http.StatusUnauthorized, do("GET", "/ext-test/data", "", cookies[0]).Code, "the session opens the route")
	require.Contains(t, do("GET", "/api/v1/session", "", cookies[0]).Body.String(), `"active":true`)
	require.Contains(t, do("GET", "/api/v1/session", "", nil).Body.String(), `"active":false`, "asking needs no credentials and is not an error")
	require.Equal(t, http.StatusOK, do("GET", "/api/v1/racks", "", cookies[0]).Code, "a session opens the API's own routes too")
	require.Equal(t, http.StatusUnauthorized, do("GET", "/ext-test/data", "", &http.Cookie{Name: sessionCookie, Value: "made-up"}).Code, "an unknown session is refused")
}

// An extension learns the telemetry subject prefix from the Mixer's
// configuration, so it can follow the logs that the Racks publish.
func TestExtensionTelemetrySubject(t *testing.T) {
	var got string
	RegisterExtension("test-subject", func(d ExtensionDeps) []Route {
		got = d.TelemetrySubject
		return nil
	})
	t.Cleanup(func() { extMu.Lock(); delete(extensions, "test-subject"); extMu.Unlock() })

	cfg := &config.MixerConfig{API: config.ApiConfig{AuthToken: "real-token"}}
	cfg.Telemetry.BaseSubject = "site.telemetry."
	_ = NewServer(&MockRegistry{}, nil, nil, nil, nil, uuid.Nil, uuid.Nil, cfg, nil, nil).Handler()
	require.Equal(t, "site.telemetry", got, "the trailing dot is not part of the prefix")
}

// An extension counts the live read sessions, for its own statistics.
func TestExtensionCountsTheReadSessions(t *testing.T) {
	var deps ExtensionDeps
	RegisterExtension("count", func(d ExtensionDeps) []Route {
		deps = d
		return []Route{{Pattern: "POST /ext-count/sign-in", Auth: AuthOwn, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			scope := ScopeRead
			if r.URL.Query().Get("write") == "yes" {
				scope = ScopeWrite
			}
			if err := d.StartSession(w, r, "a***@e***.org h:0123456789abcdef", scope); err != nil {
				http.Error(w, err.Error(), http.StatusServiceUnavailable)
			}
		})}}
	})
	t.Cleanup(func() { extMu.Lock(); delete(extensions, "count"); extMu.Unlock() })

	cfg := &config.MixerConfig{API: config.ApiConfig{AuthToken: "real-token", SessionTTL: "1h"}}
	h := NewServer(&MockRegistry{}, nil, nil, nil, nil, uuid.Nil, uuid.Nil, cfg, nil, nil).Handler()
	require.NotNil(t, deps.ReadSessions)
	count := func() int {
		n, err := deps.ReadSessions(context.Background())
		require.NoError(t, err)
		return n
	}
	require.Equal(t, 0, count())
	for _, q := range []string{"", "", "?write=yes"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("POST", "/ext-count/sign-in"+q, nil))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	}
	require.Equal(t, 2, count(), "two read sessions; a write session is not counted")
}
