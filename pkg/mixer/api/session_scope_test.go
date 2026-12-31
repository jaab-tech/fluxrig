// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/record"
	"github.com/jaab-tech/fluxrig/pkg/registry/kvstore"
)

const visitor = "visitor@example.org"

// scopeExtension signs a caller in as visitor with the scope in the query,
// and serves one route a reader may call and one it may not. Each of them
// answers with the scope it was called with.
func scopeExtension(t *testing.T) {
	t.Helper()
	answer := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		scope, ok := SessionScope(r.Context())
		if !ok {
			scope = "none"
		}
		_, _ = w.Write([]byte(scope))
	})
	RegisterExtension("scope-test", func(d ExtensionDeps) []Route {
		return []Route{
			{Pattern: "POST /ext-scope/sign-in", Auth: AuthOwn, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				err := d.StartSession(w, r, r.URL.Query().Get("subject"), Scope(r.URL.Query().Get("scope")))
				var refused *SessionError
				switch {
				case errors.As(err, &refused):
					http.Error(w, refused.Error(), refused.Status)
				case err != nil:
					http.Error(w, err.Error(), http.StatusInternalServerError)
				default:
					w.WriteHeader(http.StatusNoContent)
				}
			})},
			{Pattern: "GET /ext-scope/open", Auth: AuthSession, Read: true, Handler: answer},
			{Pattern: "GET /ext-scope/closed", Auth: AuthSession, Handler: answer},
		}
	})
	t.Cleanup(func() { extMu.Lock(); delete(extensions, "scope-test"); extMu.Unlock() })
}

func (sh *sessionHarness) signInAs(subject string, scope Scope) *http.Cookie {
	sh.t.Helper()
	rec := sh.do(call{method: "POST", path: "/ext-scope/sign-in?subject=" + subject + "&scope=" + string(scope)})
	require.Equal(sh.t, http.StatusNoContent, rec.Code, rec.Body.String())
	cookies := rec.Result().Cookies()
	require.Len(sh.t, cookies, 1)
	return cookies[0]
}

// concrete turns a route pattern into a request for it, with a value for
// each wildcard.
func concrete(pattern string) (method, path string) {
	method, path, _ = strings.Cut(pattern, " ")
	for strings.Contains(path, "{") {
		i, j := strings.Index(path, "{"), strings.Index(path, "}")
		path = path[:i] + "x" + path[j+1:]
	}
	return method, path
}

// Every route on the read list is a route of the API, with the same pattern:
// a typo in the list would close a route to readers without a word.
func TestEveryReadRouteIsARouteOfTheAPI(t *testing.T) {
	mux := newSessionHarness(t).s.apiMux()
	for _, want := range readRoutes {
		method, path := concrete(want)
		_, got := mux.Handler(httptest.NewRequest(method, path, nil))
		require.Equal(t, want, got, "the read route %q is not a route of the API", want)
	}
}

// A read session reaches the read routes and nothing else. The refusal is
// 403 whatever the method, a write with the console header included, and a
// route the read list does not name.
func TestReadSessionReachesOnlyTheReadRoutes(t *testing.T) {
	scopeExtension(t)
	sh := newSessionHarness(t)
	reader := sh.signInAs(visitor, ScopeRead)

	for _, p := range readRoutes {
		method, path := concrete(p)
		rec := sh.do(call{method: method, path: path, cookie: reader})
		require.NotEqual(t, http.StatusForbidden, rec.Code, "%s is on the read list", p)
		require.NotEqual(t, http.StatusUnauthorized, rec.Code, "%s is on the read list", p)
	}

	closed := []struct{ method, path string }{
		{"GET", "/api/v1/records"},
		{"DELETE", "/api/v1/taps/records"},
		{"GET", "/api/v1/records/export"},
		{"POST", "/api/v1/records/verify"},
		{"POST", "/api/v1/records/controls"},
		{"POST", "/api/v1/records"},
		{"GET", "/api/v1/config"},
		{"GET", "/api/v1/wasm/catalog"},
		{"GET", "/api/v1/wasm/keys"},
		{"GET", "/swagger/index.html"},
		{"POST", "/api/v1/specs"},
		{"POST", "/api/v1/scenarios"},
		{"POST", "/api/v1/scenarios/validate"},
		{"POST", "/api/v1/scenario/import"},
		{"POST", "/api/v1/scenarios/s/v1/activate"},
		{"POST", "/api/v1/racks/r/approve"},
		{"DELETE", "/api/v1/racks/r"},
		{"POST", "/api/v1/control/sim/start"},
		{"POST", "/api/v1/racks/r/gears/g/ports/p/tap"},
		{"DELETE", "/api/v1/racks/r/gears/g/ports/p/tap"},
		{"POST", "/api/v1/racks"},              // a method the route does not take
		{"GET", "/api/v1/a-route-added-later"}, // a route nobody listed
	}
	for _, c := range closed {
		rec := sh.do(call{method: c.method, path: c.path, cookie: reader, headers: withConsoleHeader})
		require.Equal(t, http.StatusForbidden, rec.Code, "%s %s is closed to a reader", c.method, c.path)
	}

	// Outside the API, a path the Mixer does not serve answers 404, as it does
	// to a token: a browser asks for /favicon.ico by itself.
	for _, path := range []string{"/favicon.ico", "/robots.txt"} {
		rec := sh.do(call{method: "GET", path: path, cookie: reader})
		require.Equal(t, http.StatusNotFound, rec.Code, "GET %s is not a refusal", path)
	}

	require.Equal(t, "read", sh.do(call{method: "GET", path: "/ext-scope/open", cookie: reader}).Body.String(),
		"an extension route that a reader may call learns the scope")
	require.Equal(t, http.StatusForbidden, sh.do(call{method: "GET", path: "/ext-scope/closed", cookie: reader}).Code,
		"an extension route that does not say so is closed to a reader")

	require.Equal(t, http.StatusNoContent, sh.do(call{method: "DELETE", path: "/api/v1/session", cookie: reader, headers: withConsoleHeader}).Code,
		"a reader ends its own session")
	require.Equal(t, http.StatusUnauthorized, sh.do(call{method: "GET", path: "/api/v1/racks", cookie: reader}).Code)
}

// A write session started by an extension reaches the whole API, and the API
// token passes over a read session that the browser also carries.
func TestWriteSessionAndTokenReachEverything(t *testing.T) {
	scopeExtension(t)
	sh := newSessionHarness(t)

	writer := sh.signInAs("operator@example.org", ScopeWrite)
	require.Equal(t, http.StatusOK, sh.do(call{method: "GET", path: "/api/v1/config", cookie: writer}).Code)
	require.Equal(t, "write", sh.do(call{method: "GET", path: "/ext-scope/closed", cookie: writer}).Body.String())

	reader := sh.signInAs(visitor, ScopeRead)
	bearer := map[string]string{"Authorization": "Bearer " + sessionToken}
	require.Equal(t, http.StatusOK, sh.do(call{method: "GET", path: "/api/v1/config", cookie: reader, headers: bearer}).Code)
	require.Equal(t, "none", sh.do(call{method: "GET", path: "/ext-scope/closed", cookie: reader, headers: bearer}).Body.String(),
		"the token is not a session")

	require.Contains(t, sh.do(call{method: "GET", path: "/api/v1/session", cookie: sh.signIn()}).Body.String(), `"scope":"write"`,
		"a session of the API token writes")
}

// A read session that writes without the console header is refused, and the
// refusal is not recorded: a reader may be anyone who signed in, and a record
// for each refusal would let them fill the trail.
func TestAReadSessionRefusedForTheHeaderIsNotRecorded(t *testing.T) {
	scopeExtension(t)
	sh := newSessionHarness(t)
	reader := sh.signInAs(visitor, ScopeRead)
	before := sh.eventsNamed("session.write")
	for _, c := range []call{
		{method: "POST", path: "/api/v1/specs", cookie: reader},
		{method: "DELETE", path: "/api/v1/session", cookie: reader},
	} {
		rec := sh.do(c)
		require.Equal(t, http.StatusForbidden, rec.Code, c.method+" "+c.path)
		require.Contains(t, rec.Body.String(), ConsoleHeader)
	}
	require.Equal(t, before, sh.eventsNamed("session.write"), "no refusal of a read session is recorded")

	writer := sh.signInAs("operator@example.org", ScopeWrite)
	require.Equal(t, http.StatusForbidden, sh.do(call{method: "DELETE", path: "/api/v1/session", cookie: writer}).Code)
	require.Equal(t, before+1, sh.eventsNamed("session.write"), "the refusal of a write session is recorded")
}

// The trail names the subject of a session, and the session status never
// carries it.
func TestTheSubjectIsInTheTrailOnly(t *testing.T) {
	scopeExtension(t)
	sh := newSessionHarness(t)
	reader := sh.signInAs(visitor, ScopeRead)

	status := sh.do(call{method: "GET", path: "/api/v1/session", cookie: reader}).Body.String()
	require.JSONEq(t, `{"active":true,"scope":"read"}`, status)
	require.NotContains(t, status, visitor)

	require.Equal(t, http.StatusNoContent, sh.do(call{method: "DELETE", path: "/api/v1/session", cookie: reader, headers: withConsoleHeader}).Code)

	actors := map[string]record.Event{}
	for _, b := range sh.events.bodies {
		var ev record.Event
		require.NoError(t, json.Unmarshal(b, &ev))
		actors[ev.Action] = ev
	}
	require.Equal(t, visitor, actors["session.create"].Actor)
	require.Equal(t, "read", actors["session.create"].Attrs["scope"])
	require.Equal(t, visitor, actors["session.end"].Actor)
}

// A session refused by StartSession says why, with a client error.
func TestStartSessionRefusesABadSession(t *testing.T) {
	scopeExtension(t)
	sh := newSessionHarness(t)
	for name, q := range map[string]string{
		"no subject":          "subject=&scope=read",
		"an unknown scope":    "subject=a@example.org&scope=admin",
		"no scope":            "subject=a@example.org&scope=",
		"a control character": "subject=a%0Ab@example.org&scope=read",
		"a long subject":      "subject=" + strings.Repeat("a", maxSubject+1) + "&scope=read",
	} {
		rec := sh.do(call{method: "POST", path: "/ext-scope/sign-in?" + q})
		require.Equal(t, http.StatusBadRequest, rec.Code, name)
		require.Empty(t, rec.Result().Cookies(), name)
	}
}

// A session of the API token keeps the value every Mixer reads. Any other
// session is a value that a Mixer without scopes refuses, so a Mixer of an
// older release in the same cluster cannot take a reader for a writer.
func TestSessionValuesInTheBucket(t *testing.T) {
	end := time.Unix(0, 1_800_000_000_000_000_000)

	token, err := encodeSession(session{End: end, Scope: ScopeWrite})
	require.NoError(t, err)
	require.Equal(t, "1800000000000000000", string(token))

	read, err := encodeSession(session{End: end, Scope: ScopeRead, Subject: visitor})
	require.NoError(t, err)
	require.True(t, json.Valid(read))
	require.NotRegexp(t, `^[0-9]+$`, string(read))
	got, ok := decodeSession(read)
	require.True(t, ok)
	require.Equal(t, session{End: end, Scope: ScopeRead, Subject: visitor}, got)

	got, ok = decodeSession(token)
	require.True(t, ok)
	require.Equal(t, ScopeWrite, got.Scope)

	for _, bad := range []string{`{"end":1,"scope":"admin"}`, `{"end":1}`, `not a session`} {
		_, ok := decodeSession([]byte(bad))
		require.False(t, ok, bad)
	}
}

// A read session lives in the shared bucket like any other: the other Mixer
// keeps it a reader.
func TestReadSessionIsAReaderOnEveryMixer(t *testing.T) {
	scopeExtension(t)
	bucket := kvstore.NewMemoryBucket(time.Hour)
	a, b := newSessionHarness(t), newSessionHarness(t)
	a.s.WithSessionBucket(bucket, time.Second)
	b.s.WithSessionBucket(bucket, time.Second)

	reader := a.signInAs(visitor, ScopeRead)
	require.Contains(t, b.do(call{method: "GET", path: "/api/v1/session", cookie: reader}).Body.String(), `"scope":"read"`)
	require.Equal(t, http.StatusForbidden, b.do(call{method: "GET", path: "/api/v1/records", cookie: reader}).Code)
	require.Equal(t, http.StatusOK, b.do(call{method: "GET", path: "/api/v1/racks", cookie: reader}).Code)
}

// Past api.max_read_sessions a reader is refused until a session ends. The
// sessions of the API token and the write sessions are not counted.
func TestReadSessionsAreCapped(t *testing.T) {
	scopeExtension(t)
	sh := newSessionHarness(t)
	sh.s.cfg.API.MaxReadSessions = 2

	first := sh.signInAs("a@example.org", ScopeRead)
	sh.signInAs("b@example.org", ScopeRead)
	refused := sh.do(call{method: "POST", path: "/ext-scope/sign-in?subject=c@example.org&scope=read"})
	require.Equal(t, http.StatusServiceUnavailable, refused.Code)
	require.Empty(t, refused.Result().Cookies())

	sh.signIn()
	sh.signInAs("operator@example.org", ScopeWrite)

	require.Equal(t, http.StatusNoContent, sh.do(call{method: "DELETE", path: "/api/v1/session", cookie: first, headers: withConsoleHeader}).Code)
	sh.signInAs("c@example.org", ScopeRead)
}

// The keys of read sessions carry a prefix, so they are counted from the keys
// alone. A cookie that forges the prefix names no session.
func TestReadSessionKeys(t *testing.T) {
	scopeExtension(t)
	bucket := kvstore.NewMemoryBucket(time.Hour)
	sh := newSessionHarness(t)
	sh.s.WithSessionBucket(bucket, time.Second)

	reader := sh.signInAs(visitor, ScopeRead)
	require.True(t, strings.HasPrefix(reader.Value, readIDPrefix))
	keys, err := bucket.Keys(context.Background(), readKeyPrefix)
	require.NoError(t, err)
	require.Equal(t, []string{sessionKey(reader.Value)}, keys)

	writer := sh.signIn()
	require.False(t, strings.HasPrefix(sessionKey(writer.Value), readKeyPrefix))
	forged := &http.Cookie{Name: sessionCookie, Value: readIDPrefix + writer.Value}
	require.Equal(t, http.StatusUnauthorized, sh.do(call{method: "GET", path: "/api/v1/racks", cookie: forged}).Code)
}

// Past api.read_session_max_requests a reader's request is refused with 429
// while the others are open. A session of the token has no such cap.
func TestReadSessionRequestsAreCapped(t *testing.T) {
	scopeExtension(t)
	held := make(chan struct{})
	entered := make(chan struct{}, 4)
	RegisterExtension("hold-test", func(ExtensionDeps) []Route {
		return []Route{{Pattern: "GET /ext-hold", Auth: AuthSession, Read: true, Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			entered <- struct{}{}
			<-held
		})}}
	})
	t.Cleanup(func() { extMu.Lock(); delete(extensions, "hold-test"); extMu.Unlock() })
	sh := newSessionHarness(t)
	sh.s.cfg.API.ReadSessionMaxRequests = 1

	reader := sh.signInAs(visitor, ScopeRead)
	done := make(chan int, 1)
	go func() { done <- sh.do(call{method: "GET", path: "/ext-hold", cookie: reader}).Code }()
	<-entered

	over := sh.do(call{method: "GET", path: "/api/v1/racks", cookie: reader})
	require.Equal(t, http.StatusTooManyRequests, over.Code)
	require.Equal(t, "1", over.Header().Get("Retry-After"))
	other := sh.signInAs("other@example.org", ScopeRead)
	require.Equal(t, http.StatusOK, sh.do(call{method: "GET", path: "/api/v1/racks", cookie: other}).Code, "the cap is per session")
	require.Equal(t, http.StatusOK, sh.do(call{method: "GET", path: "/api/v1/racks", cookie: sh.signIn()}).Code, "a session of the token is not capped")

	close(held)
	require.Equal(t, http.StatusOK, <-done)
	require.Equal(t, http.StatusOK, sh.do(call{method: "GET", path: "/api/v1/racks", cookie: reader}).Code, "the place is given back")
}

// The refusals of the in-flight cap are logged at most once an interval:
// the first at once, then the count since the line before.
func TestRefusalCountLogsOnceAnInterval(t *testing.T) {
	var c refusalCount
	t0 := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	n, log := c.note(t0, time.Minute)
	require.True(t, log, "the first refusal is logged")
	require.Equal(t, 1, n)
	for i := 1; i <= 3; i++ {
		_, log = c.note(t0.Add(time.Duration(i)*time.Second), time.Minute)
		require.False(t, log, "within the interval nothing is logged")
	}
	n, log = c.note(t0.Add(time.Minute), time.Minute)
	require.True(t, log, "the interval has passed")
	require.Equal(t, 4, n, "the line counts the refusals since the line before")
}
