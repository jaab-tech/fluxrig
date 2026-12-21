// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/config"
	"github.com/jaab-tech/fluxrig/pkg/record"
	"github.com/jaab-tech/fluxrig/pkg/registry/kvstore"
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

	later := time.Now().Add(time.Hour + time.Second)
	sh.s.sessions.now = func() time.Time { return later }

	require.Contains(t, sh.do(call{method: "GET", path: "/api/v1/session", cookie: cookie}).Body.String(), `"active":false`)
	require.Equal(t, http.StatusUnauthorized, sh.do(call{method: "GET", path: "/api/v1/racks", cookie: cookie}).Code)
	sh.s.sessions.mu.Lock()
	_, kept := sh.s.sessions.seen[sessionKey(cookie.Value)]
	sh.s.sessions.mu.Unlock()
	require.False(t, kept, "an expired session is dropped as it is found")
}

// A new session drops the ones this Mixer saw that ended before it.
func TestNewSessionForgetsTheEnded(t *testing.T) {
	sh := newSessionHarness(t)
	old := sh.signIn()
	later := time.Now().Add(time.Hour + time.Second)
	sh.s.sessions.now = func() time.Time { return later }
	fresh := sh.signIn()
	sh.s.sessions.mu.Lock()
	defer sh.s.sessions.mu.Unlock()
	require.NotContains(t, sh.s.sessions.seen, sessionKey(old.Value))
	require.Contains(t, sh.s.sessions.seen, sessionKey(fresh.Value))
}

// failingBucket is a bucket that the bus cannot reach.
type failingBucket struct {
	kvstore.Bucket
	err error
}

func (f *failingBucket) Get(context.Context, string) ([]byte, uint64, error) { return nil, 0, f.err }
func (f *failingBucket) Put(context.Context, string, []byte) (uint64, error) { return 0, f.err }
func (f *failingBucket) Delete(context.Context, string, uint64) error        { return f.err }

// Two Mixers that share the session bucket accept each other's sessions, and
// a sign-out on one ends the session on both.
func TestSessionsAreSharedThroughTheBucket(t *testing.T) {
	bucket := kvstore.NewMemoryBucket(time.Hour)
	a, b := newSessionHarness(t), newSessionHarness(t)
	a.s.WithSessionBucket(bucket, time.Second)
	b.s.WithSessionBucket(bucket, time.Second)

	cookie := a.signIn()
	require.Contains(t, b.do(call{method: "GET", path: "/api/v1/session", cookie: cookie}).Body.String(), `"active":true`)
	require.NotEqual(t, http.StatusUnauthorized, b.do(call{method: "GET", path: "/api/v1/racks", cookie: cookie}).Code,
		"the other Mixer accepts the session")

	// The bucket holds the hash of the id, never a value a browser could send.
	keys, err := bucket.Keys(context.Background(), "")
	require.NoError(t, err)
	require.Equal(t, []string{sessionKey(cookie.Value)}, keys)
	require.NotContains(t, keys, cookie.Value)

	require.Equal(t, http.StatusNoContent, b.do(call{method: "DELETE", path: "/api/v1/session", cookie: cookie, headers: withConsoleHeader}).Code)
	require.Contains(t, a.do(call{method: "GET", path: "/api/v1/session", cookie: cookie}).Body.String(), `"active":false`,
		"the sign-out on one Mixer ends the session on the other")
	require.Equal(t, http.StatusUnauthorized, a.do(call{method: "GET", path: "/api/v1/racks", cookie: cookie}).Code)
}

// A session outlives a restart of its Mixer: a new Mixer on the same bucket
// accepts it.
func TestSessionOutlivesARestart(t *testing.T) {
	bucket := kvstore.NewMemoryBucket(time.Hour)
	before := newSessionHarness(t)
	before.s.WithSessionBucket(bucket, time.Second)
	cookie := before.signIn()

	after := newSessionHarness(t)
	after.s.WithSessionBucket(bucket, time.Second)
	require.Contains(t, after.do(call{method: "GET", path: "/api/v1/session", cookie: cookie}).Body.String(), `"active":true`)
}

// While the bucket cannot be read, the sessions this Mixer saw still count
// until they end, and no new session can start.
func TestSessionsWhenTheBucketCannotBeRead(t *testing.T) {
	sh := newSessionHarness(t)
	bucket := &failingBucket{Bucket: kvstore.NewMemoryBucket(time.Hour)}
	sh.s.WithSessionBucket(bucket, time.Second)
	cookie := sh.signIn()
	other := &http.Cookie{Name: cookie.Name, Value: strings.Repeat("ab", 32)}

	bucket.err = errors.New("nats: timeout")
	require.Contains(t, sh.do(call{method: "GET", path: "/api/v1/session", cookie: cookie}).Body.String(), `"active":true`,
		"a session this Mixer saw still counts")
	require.Contains(t, sh.do(call{method: "GET", path: "/api/v1/session", cookie: other}).Body.String(), `"active":false`,
		"a session it never saw does not")
	later := time.Now().Add(time.Hour + time.Second)
	sh.s.sessions.now = func() time.Time { return later }
	require.Contains(t, sh.do(call{method: "GET", path: "/api/v1/session", cookie: cookie}).Body.String(), `"active":false`,
		"until it ends")

	sh.s.sessions.now = time.Now
	rec := sh.do(call{method: "POST", path: "/api/v1/session", body: `{"token":"` + sessionToken + `"}`})
	require.Equal(t, http.StatusServiceUnavailable, rec.Code, "a session that cannot be kept is not given")
	require.Empty(t, rec.Result().Cookies())
}

// A request that ends before the bucket answers is not a bucket that cannot be
// read: it logs no warning.
func TestSessionReadOfAnEndedRequestIsQuiet(t *testing.T) {
	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })
	bucket := &failingBucket{Bucket: kvstore.NewMemoryBucket(time.Hour)}
	ss := newSessionStore(bucket, time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	bucket.err = context.Canceled
	_, ok := ss.live(ctx, strings.Repeat("ab", 32))
	require.False(t, ok)
	require.Empty(t, logs.String(), "a request that ended first says nothing about the bucket")

	bucket.err = errors.New("nats: timeout")
	_, ok = ss.live(context.Background(), strings.Repeat("ab", 32))
	require.False(t, ok)
	require.Contains(t, logs.String(), "The session bucket cannot be read")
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

// The session cookie carries Secure when the Mixer serves TLS, and with
// api.session_cookie_secure = "always" also when it does not: a proxy in
// front ends TLS and reaches the Mixer over plain HTTP. The cookie that a
// sign-out clears carries the same flag as the one that a sign-in set.
func TestSessionCookieSecure(t *testing.T) {
	for _, tc := range []struct {
		setting string
		tls     bool
		want    bool
	}{
		{setting: "", tls: false, want: false},
		{setting: "", tls: true, want: true},
		{setting: config.SessionCookieSecureAuto, tls: false, want: false},
		{setting: config.SessionCookieSecureAuto, tls: true, want: true},
		{setting: config.SessionCookieSecureAlways, tls: false, want: true},
		{setting: config.SessionCookieSecureAlways, tls: true, want: true},
	} {
		t.Run(fmt.Sprintf("%q tls=%v", tc.setting, tc.tls), func(t *testing.T) {
			sh := newSessionHarness(t)
			sh.s.cfg.API.SessionCookieSecure = tc.setting
			send := func(method, body string, cookie *http.Cookie) *http.Cookie {
				req := httptest.NewRequest(method, "/api/v1/session", strings.NewReader(body))
				if tc.tls {
					req.TLS = &tls.ConnectionState{}
				}
				if cookie != nil {
					req.AddCookie(cookie)
					req.Header.Set(ConsoleHeader, ConsoleHeaderValue)
				}
				w := httptest.NewRecorder()
				sh.h.ServeHTTP(w, req)
				require.Equal(t, http.StatusNoContent, w.Code)
				cookies := w.Result().Cookies()
				require.Len(t, cookies, 1)
				return cookies[0]
			}
			set := send("POST", `{"token":"`+sessionToken+`"}`, nil)
			require.Equal(t, tc.want, set.Secure, "the cookie of a sign-in")
			require.True(t, set.HttpOnly)
			require.Equal(t, http.SameSiteStrictMode, set.SameSite)
			cleared := send("DELETE", "", set)
			require.Equal(t, tc.want, cleared.Secure, "the cookie that a sign-out clears")
		})
	}
}
