// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/config"
	"github.com/jaab-tech/fluxrig/pkg/record"
)

const sessionToken = "real-token"

// sessionHarness is a Mixer API with a token, a registry, and an audit trail
// that keeps what it is told.
type sessionHarness struct {
	t      *testing.T
	s      *Server
	h      http.Handler
	events *rawPub
}

func newSessionHarness(t *testing.T) *sessionHarness {
	t.Helper()
	cfg := &config.MixerConfig{API: config.ApiConfig{AuthToken: sessionToken, SessionTTL: "1h"}}
	s := NewServer(&MockRegistry{}, nil, nil, nil, nil, uuid.Nil, uuid.Nil, cfg, nil, nil)
	pub := &rawPub{}
	s.records = &record.Emitter{Pub: pub, Subject: "flux.record.mixer"}
	return &sessionHarness{t: t, s: s, h: s.Handler(), events: pub}
}

type call struct {
	method, path, body string
	cookie             *http.Cookie
	headers            map[string]string
}

func (sh *sessionHarness) do(c call) *httptest.ResponseRecorder {
	sh.t.Helper()
	req := httptest.NewRequest(c.method, c.path, strings.NewReader(c.body))
	if c.cookie != nil {
		req.AddCookie(c.cookie)
	}
	for k, v := range c.headers {
		req.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	sh.h.ServeHTTP(w, req)
	return w
}

func (sh *sessionHarness) signIn() *http.Cookie {
	sh.t.Helper()
	rec := sh.do(call{method: "POST", path: "/api/v1/session", body: `{"token":"` + sessionToken + `"}`})
	require.Equal(sh.t, http.StatusNoContent, rec.Code)
	cookies := rec.Result().Cookies()
	require.Len(sh.t, cookies, 1)
	return cookies[0]
}

// eventsNamed counts the audit events recorded for an action.
func (sh *sessionHarness) eventsNamed(action string) int {
	n := 0
	for _, b := range sh.events.bodies {
		if strings.Contains(string(b), `"action":"`+action+`"`) {
			n++
		}
	}
	return n
}

var withConsoleHeader = map[string]string{ConsoleHeader: ConsoleHeaderValue}

// A session opens the whole API, and a write made with it must send the
// console header. The bearer token is unaffected, also when a stale cookie
// comes with it.
func TestSessionWritesNeedTheConsoleHeader(t *testing.T) {
	sh := newSessionHarness(t)
	cookie := sh.signIn()
	bearer := map[string]string{"Authorization": "Bearer " + sessionToken}

	require.Equal(t, http.StatusOK, sh.do(call{method: "GET", path: "/api/v1/racks", cookie: cookie}).Code, "a read needs no header")

	// No spec store is configured, so a write that gets past the checks
	// answers 503 and one that does not answers 403 or 401.
	write := "/api/v1/specs"
	refused := sh.do(call{method: "POST", path: write, cookie: cookie})
	require.Equal(t, http.StatusForbidden, refused.Code, refused.Body.String())
	require.Contains(t, refused.Body.String(), ConsoleHeader)
	require.Equal(t, http.StatusServiceUnavailable, sh.do(call{method: "POST", path: write, cookie: cookie, headers: withConsoleHeader}).Code,
		"with the header a write is the API's own business")
	require.Equal(t, http.StatusServiceUnavailable, sh.do(call{method: "POST", path: write, headers: bearer}).Code,
		"a bearer write needs no header")
	require.Equal(t, http.StatusServiceUnavailable, sh.do(call{method: "POST", path: write, cookie: cookie, headers: bearer}).Code,
		"a valid bearer is not made to send the header because a cookie came with it")
	require.Equal(t, http.StatusUnauthorized, sh.do(call{method: "POST", path: write, headers: withConsoleHeader}).Code,
		"the header authenticates nothing by itself")
	require.Equal(t, 1, sh.eventsNamed("session.write"), "the refused write is recorded")
}

func TestSessionWithAWrongOrMissingTokenIsRefusedAndRecorded(t *testing.T) {
	sh := newSessionHarness(t)
	require.Equal(t, http.StatusUnauthorized, sh.do(call{method: "POST", path: "/api/v1/session", body: `{"token":"wrong"}`}).Code)
	require.Equal(t, http.StatusBadRequest, sh.do(call{method: "POST", path: "/api/v1/session", body: `not json`}).Code)
	require.Equal(t, 1, sh.eventsNamed("session.create"))
	require.Contains(t, string(sh.events.bodies[0]), `"outcome":"refused"`)
}

// A session expires on its own: it is refused, it is dropped, and asking says so.
func TestSessionExpires(t *testing.T) {
	sh := newSessionHarness(t)
	cookie := sh.signIn()
	require.Contains(t, sh.do(call{method: "GET", path: "/api/v1/session", cookie: cookie}).Body.String(), `"active":true`)

	sh.s.sessions.mu.Lock()
	sh.s.sessions.expires[cookie.Value] = time.Now().Add(-time.Second)
	sh.s.sessions.mu.Unlock()

	require.Contains(t, sh.do(call{method: "GET", path: "/api/v1/session", cookie: cookie}).Body.String(), `"active":false`)
	require.Equal(t, http.StatusUnauthorized, sh.do(call{method: "GET", path: "/api/v1/racks", cookie: cookie}).Code)
	sh.s.sessions.mu.Lock()
	_, kept := sh.s.sessions.expires[cookie.Value]
	sh.s.sessions.mu.Unlock()
	require.False(t, kept, "an expired session is dropped as it is found")
}

// A new session sweeps the ones that expired before it.
func TestNewSessionSweepsTheExpired(t *testing.T) {
	sh := newSessionHarness(t)
	old := sh.signIn()
	sh.s.sessions.mu.Lock()
	sh.s.sessions.expires[old.Value] = time.Now().Add(-time.Minute)
	sh.s.sessions.mu.Unlock()
	fresh := sh.signIn()
	sh.s.sessions.mu.Lock()
	defer sh.s.sessions.mu.Unlock()
	require.NotContains(t, sh.s.sessions.expires, old.Value)
	require.Contains(t, sh.s.sessions.expires, fresh.Value)
}

func TestSignOut(t *testing.T) {
	sh := newSessionHarness(t)
	cookie := sh.signIn()

	refused := sh.do(call{method: "DELETE", path: "/api/v1/session", cookie: cookie})
	require.Equal(t, http.StatusForbidden, refused.Code, "a live session ends only with the header")
	require.Contains(t, sh.do(call{method: "GET", path: "/api/v1/session", cookie: cookie}).Body.String(), `"active":true`, "the refused sign-out left it live")

	out := sh.do(call{method: "DELETE", path: "/api/v1/session", cookie: cookie, headers: withConsoleHeader})
	require.Equal(t, http.StatusNoContent, out.Code)
	cleared := out.Result().Cookies()
	require.Len(t, cleared, 1)
	require.Negative(t, cleared[0].MaxAge, "the cookie is cleared")
	require.Contains(t, sh.do(call{method: "GET", path: "/api/v1/session", cookie: cookie}).Body.String(), `"active":false`)
	require.Equal(t, http.StatusUnauthorized, sh.do(call{method: "GET", path: "/api/v1/racks", cookie: cookie}).Code, "the ended session opens nothing")
	require.Equal(t, 1, sh.eventsNamed("session.end"))

	again := sh.do(call{method: "DELETE", path: "/api/v1/session", cookie: cookie})
	require.Equal(t, http.StatusNoContent, again.Code, "with nothing to end the answer is the same")
	require.Equal(t, 1, sh.eventsNamed("session.end"), "and nothing more is recorded")
}

func TestSessionTTLDefaultsWhenTheConfigDoesNotParse(t *testing.T) {
	s := &Server{cfg: &config.MixerConfig{API: config.ApiConfig{SessionTTL: "soon"}}}
	require.Equal(t, defaultSessionTTL, s.sessionTTL())
	s.cfg.API.SessionTTL = "30m"
	require.Equal(t, 30*time.Minute, s.sessionTTL())
}
