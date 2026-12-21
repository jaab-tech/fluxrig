// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// fakeClock is a clock that a test moves by hand.
type fakeClock struct{ t time.Time }

func (c *fakeClock) now() time.Time          { return c.t }
func (c *fakeClock) advance(d time.Duration) { c.t = c.t.Add(d) }

func newFakeClock() *fakeClock { return &fakeClock{t: time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)} }

func TestSigninLimitPerAddress(t *testing.T) {
	clock := newFakeClock()
	l := newSigninLimit(time.Minute, 0, 2, clock.now)

	require.Empty(t, l.admit("a").refusedBy)
	require.Empty(t, l.admit("a").refusedBy)
	d := l.admit("a")
	require.Equal(t, signinLimitAddress, d.refusedBy)
	require.True(t, d.first, "the first refusal of the window")
	require.Equal(t, time.Minute, d.retryAfter)
	require.False(t, l.admit("a").first, "a later refusal of the same window")
	require.Empty(t, l.admit("b").refusedBy, "another address has its own count")

	clock.advance(30 * time.Second)
	require.Equal(t, 30*time.Second, l.admit("a").retryAfter, "Retry-After is what is left of the window")

	clock.advance(30 * time.Second)
	d = l.admit("a")
	require.Empty(t, d.refusedBy, "a new window starts from zero")
	require.Equal(t, map[string]int{signinLimitAddress: 3}, d.closed, "the passed window hands over its refusals once")
	require.Nil(t, l.admit("a").closed)
}

func TestSigninLimitGlobalComesFirst(t *testing.T) {
	clock := newFakeClock()
	l := newSigninLimit(time.Minute, 3, 2, clock.now)

	require.Empty(t, l.admit("a").refusedBy)
	require.Empty(t, l.admit("b").refusedBy)
	require.Empty(t, l.admit("c").refusedBy)
	d := l.admit("d")
	require.Equal(t, signinLimitGlobal, d.refusedBy, "past the global limit every address is refused")
	require.Len(t, l.perAddr, 3, "a refused attempt adds no address to the map")
}

func TestSigninLimitZeroSetsNoLimit(t *testing.T) {
	l := newSigninLimit(time.Minute, 0, 0, newFakeClock().now)
	for range 1000 {
		require.Empty(t, l.admit("a").refusedBy)
	}
}

func TestClientAddress(t *testing.T) {
	r := httptest.NewRequest("POST", "/api/v1/session", nil)
	r.RemoteAddr = "192.0.2.7:51000"
	r.Header.Set("X-Forwarded-For", "198.51.100.9, 192.0.2.7")
	require.Equal(t, "192.0.2.7", clientAddress(r, ""), "without the setting the header is not trusted")
	require.Equal(t, "198.51.100.9", clientAddress(r, "X-Forwarded-For"), "the first address of the header")
	require.Equal(t, "192.0.2.7", clientAddress(r, "CF-Connecting-IP"), "a header the request does not carry")
}

// signinHarness is a session harness whose sign-in limit runs on a clock
// that the test moves.
func signinHarness(t *testing.T, max, perAddr int) (*sessionHarness, *fakeClock) {
	sh := newSessionHarness(t)
	clock := newFakeClock()
	sh.s.signin = newSigninLimit(time.Minute, max, perAddr, clock.now)
	return sh, clock
}

func (sh *sessionHarness) signInWith(token string) *httptest.ResponseRecorder {
	return sh.do(call{method: "POST", path: "/api/v1/session", body: `{"token":"` + token + `"}`})
}

// Past the limit a sign-in gets 429 with Retry-After, with a wrong token and
// with the right one, so a refusal says nothing about the token. The trail
// records each wrong token under the limit, one record when the refusals
// start, and one with their count after the window.
func TestSigninLimitOnTheAPI(t *testing.T) {
	sh, clock := signinHarness(t, 0, 3)

	for range 3 {
		require.Equal(t, http.StatusUnauthorized, sh.signInWith("wrong").Code)
	}
	for _, token := range []string{"wrong", sessionToken, "wrong", "wrong"} {
		rec := sh.signInWith(token)
		require.Equal(t, http.StatusTooManyRequests, rec.Code, "token %q past the limit", token)
		require.Equal(t, strconv.Itoa(60), rec.Header().Get("Retry-After"))
	}
	require.Equal(t, 3, sh.recordsWith(`"reason":"wrong token"`))
	require.Equal(t, 1, sh.recordsWith("too many sign-in attempts"), "one record however many refusals")

	clock.advance(time.Minute)
	require.Equal(t, http.StatusNoContent, sh.signInWith(sessionToken).Code, "a new window lets the right token in")
	require.Equal(t, 1, sh.recordsWith(`"refused":"4"`), "the passed window is counted in one record")
	require.Equal(t, 2, sh.recordsWith("too many sign-in attempts"))
}

// recordsWith counts the audit records whose JSON contains s.
func (sh *sessionHarness) recordsWith(s string) int {
	n := 0
	for _, b := range sh.events.bodies {
		if strings.Contains(string(b), s) {
			n++
		}
	}
	return n
}

// A record of a request made in a browser session says so, with a short
// reference to the session: two people who sign in with the same token are
// both "api", and the reference tells their sessions apart. A request with
// the bearer token gets neither attribute.
func TestRecordsNameTheSession(t *testing.T) {
	sh := newSessionHarness(t)
	first := sh.signIn()
	second := sh.signIn()
	require.NotEqual(t, sessionRef(first.Value), sessionRef(second.Value))
	for _, c := range []*http.Cookie{first, second} {
		require.Equal(t, 1, sh.recordsWith(`"session":"`+sessionRef(c.Value)+`"`), "the sign-in names its session")
	}
	require.Equal(t, 2, sh.recordsWith(`"auth":"session"`))

	require.Equal(t, http.StatusNoContent, sh.do(call{method: "DELETE", path: "/api/v1/session", cookie: first, headers: withConsoleHeader}).Code)
	require.Equal(t, 2, sh.recordsWith(`"session":"`+sessionRef(first.Value)+`"`), "the sign-out names the same session")

	require.Equal(t, http.StatusUnauthorized, sh.signInWith("wrong").Code)
	require.Equal(t, 3, sh.recordsWith(`"auth":"session"`), "a refused sign-in has no session to name")
}
