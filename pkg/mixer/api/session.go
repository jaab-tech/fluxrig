// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/jaab-tech/fluxrig/pkg/record"
	"github.com/jaab-tech/fluxrig/pkg/security"
)

// A browser session stands for the API token without keeping the token in the
// browser. POST /api/v1/session turns the token into a cookie. A request that
// carries a live session is authenticated as one with the token, for the whole
// API and for the routes of the extensions that take AuthSession.
//
// The cookie is HttpOnly and SameSite=Strict, and a request that changes
// something and is authenticated by it must also send ConsoleHeader. A plain
// form cannot send a custom header, and a script of another site cannot send
// one without a cross-origin preflight that the Mixer does not grant, so a
// page of another site cannot make the browser write with the session.
// A request that carries the bearer token is not subject to the check.

// sessionCookie names the cookie of a browser session.
const sessionCookie = "fluxrig_session"

// ConsoleHeader is the header that a write authenticated by a session cookie
// must carry, with the value ConsoleHeaderValue.
const (
	ConsoleHeader      = "X-Fluxrig-Console"
	ConsoleHeaderValue = "1"
)

// defaultSessionTTL applies when api.session_ttl does not parse.
const defaultSessionTTL = 8 * time.Hour

// maxSessionBody bounds the body of a sign-in: a token and a field name.
const maxSessionBody = 4096

type sessions struct {
	mu      sync.Mutex
	expires map[string]time.Time
}

// sweep drops the sessions that have expired. The caller holds the lock.
func (ss *sessions) sweep(now time.Time) {
	for id, exp := range ss.expires {
		if now.After(exp) {
			delete(ss.expires, id)
		}
	}
}

func (s *Server) sessionTTL() time.Duration {
	if s.cfg != nil {
		if d, err := time.ParseDuration(s.cfg.API.SessionTTL); err == nil && d > 0 {
			return d
		}
	}
	return defaultSessionTTL
}

// handleSessionCreate turns the auth token into a session cookie. The token
// arrives in the request body, never in the URL.
//
//	@Summary		Sign in with the API token
//	@Description	Turns the API token into a session cookie (HttpOnly, SameSite=Strict) that lasts api.session_ttl. The token is not kept in the browser. A request that changes something and carries the cookie must also send the X-Fluxrig-Console: 1 header.
//	@Tags			session
//	@Accept			json
//	@Param			body	body	object{token=string}	true	"The API token"
//	@Success		204		"signed in; the cookie is set"
//	@Failure		400		{string}	string	"the body is not {\"token\": \"...\"}"
//	@Failure		401		{string}	string	"unauthorized"
//	@Router			/session [post]
func (s *Server) handleSessionCreate(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Token string `json:"token"`
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxSessionBody)
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "the body must be {\"token\": \"...\"}", http.StatusBadRequest)
		return
	}
	if s.cfg == nil || s.cfg.API.AuthToken == "" || !security.SecretsEqual(body.Token, s.cfg.API.AuthToken) {
		s.emit(r.Context(), record.Event{Type: "access", Action: "session.create", Object: "api", Outcome: "refused", Reason: "wrong token"})
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		http.Error(w, "cannot make a session", http.StatusInternalServerError)
		return
	}
	id := hex.EncodeToString(raw)
	ttl := s.sessionTTL()
	now := time.Now()
	s.sessions.mu.Lock()
	if s.sessions.expires == nil {
		s.sessions.expires = map[string]time.Time{}
	}
	s.sessions.sweep(now)
	s.sessions.expires[id] = now.Add(ttl)
	s.sessions.mu.Unlock()
	http.SetCookie(w, &http.Cookie{
		Name: sessionCookie, Value: id, Path: "/", HttpOnly: true,
		SameSite: http.SameSiteStrictMode, Secure: r.TLS != nil, MaxAge: int(ttl.Seconds()),
	})
	s.emit(r.Context(), record.Event{Type: "access", Action: "session.create", Object: "api", Outcome: "ok"})
	w.WriteHeader(http.StatusNoContent)
}

// handleSessionCheck answers whether the caller holds a live session, with 200
// either way, so a page can ask before it shows a sign-in form.
//
//	@Summary		Is there a live session
//	@Description	Answers {"active": true} when the cookie names a live session and {"active": false} otherwise, with 200 either way and no credentials.
//	@Tags			session
//	@Produce		json
//	@Success		200	{object}	object{active=bool}
//	@Router			/session [get]
func (s *Server) handleSessionCheck(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(map[string]bool{"active": s.liveSession(r)})
}

// handleSessionEnd ends the caller's session on the Mixer and clears the
// cookie. It is idempotent: with no live session there is nothing to end, and
// the answer is the same.
//
//	@Summary		Sign out
//	@Description	Ends the session that the cookie names and clears the cookie. A live session must also send the X-Fluxrig-Console: 1 header. With no live session the answer is the same.
//	@Tags			session
//	@Success		204	"signed out"
//	@Failure		403	{string}	string	"a live session must send the X-Fluxrig-Console header"
//	@Router			/session [delete]
func (s *Server) handleSessionEnd(w http.ResponseWriter, r *http.Request) {
	if s.liveSession(r) && !hasConsoleHeader(r) {
		s.refuseWithoutHeader(w, r)
		return
	}
	if c, err := r.Cookie(sessionCookie); err == nil && c.Value != "" {
		s.sessions.mu.Lock()
		_, existed := s.sessions.expires[c.Value]
		delete(s.sessions.expires, c.Value)
		s.sessions.mu.Unlock()
		if existed {
			s.emit(r.Context(), record.Event{Type: "access", Action: "session.end", Object: "api", Outcome: "ok"})
		}
	}
	http.SetCookie(w, &http.Cookie{
		Name: sessionCookie, Value: "", Path: "/", HttpOnly: true,
		SameSite: http.SameSiteStrictMode, Secure: r.TLS != nil, MaxAge: -1,
	})
	w.WriteHeader(http.StatusNoContent)
}

// liveSession reports whether the request carries a session that has not
// expired. An expired session is dropped as it is found.
func (s *Server) liveSession(r *http.Request) bool {
	c, err := r.Cookie(sessionCookie)
	if err != nil || c.Value == "" {
		return false
	}
	now := time.Now()
	s.sessions.mu.Lock()
	defer s.sessions.mu.Unlock()
	exp, ok := s.sessions.expires[c.Value]
	if ok && now.After(exp) {
		delete(s.sessions.expires, c.Value)
		return false
	}
	return ok
}

// changesState reports whether a method may change something. GET, HEAD and
// OPTIONS do not.
func changesState(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return false
	}
	return true
}

func hasConsoleHeader(r *http.Request) bool {
	return r.Header.Get(ConsoleHeader) == ConsoleHeaderValue
}

func (s *Server) refuseWithoutHeader(w http.ResponseWriter, r *http.Request) {
	s.emit(r.Context(), record.Event{Type: "access", Action: "session.write", Object: r.Method + " " + r.URL.Path,
		Outcome: "refused", Reason: "no " + ConsoleHeader + " header"})
	http.Error(w, "a write made with a browser session must send the "+ConsoleHeader+": "+ConsoleHeaderValue+" header", http.StatusForbidden)
}

// hasValidBearer reports whether the request carries the API token as a bearer
// credential. Another site cannot make a browser send that header, so a request
// that has it is not subject to the console header.
func (s *Server) hasValidBearer(r *http.Request) bool {
	if s.cfg == nil || s.cfg.API.AuthToken == "" {
		return false
	}
	const prefix = "Bearer "
	auth := r.Header.Get("Authorization")
	return strings.HasPrefix(auth, prefix) && security.SecretsEqual(strings.TrimPrefix(auth, prefix), s.cfg.API.AuthToken)
}

// sessionAuth accepts the bearer token, or a live session cookie. A request
// that changes something and is authenticated by the cookie alone must carry
// ConsoleHeader.
func (s *Server) sessionAuth(next http.Handler) http.Handler {
	bearer := s.authMiddleware(next)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.liveSession(r) && !s.hasValidBearer(r) {
			if changesState(r.Method) && !hasConsoleHeader(r) {
				s.refuseWithoutHeader(w, r)
				return
			}
			next.ServeHTTP(w, r)
			return
		}
		bearer.ServeHTTP(w, r)
	})
}
