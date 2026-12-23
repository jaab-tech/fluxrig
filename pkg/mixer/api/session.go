// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/jaab-tech/fluxrig/pkg/config"
	"github.com/jaab-tech/fluxrig/pkg/record"
	"github.com/jaab-tech/fluxrig/pkg/registry/kvstore"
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
//
// A session has a scope. A session made from the API token has ScopeWrite and
// reaches the whole API. A session that an extension starts (StartSession)
// may have ScopeRead: it reaches only the routes that say a reader may call
// them, readRoutes for the API and Route.Read for an extension. Every other
// route answers 403, so a route added later is closed to a reader until
// somebody opens it. The method does not decide, because some POST routes
// only read and the audit trail is read by GET.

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

// defaultSessionTimeout bounds a read or a write of the sessions when the
// Mixer is not given a bound (mixer.forward_timeout).
const defaultSessionTimeout = 5 * time.Second

// maxSessionBody bounds the body of a sign-in: a token and a field name.
const maxSessionBody = 4096

// maxSubject bounds the subject of a session, which the audit trail records
// on every action of the session. An email address is at most 254 bytes.
const maxSubject = 256

// Scope says what a session may do.
type Scope string

const (
	// ScopeWrite reaches the whole API, as the API token does.
	ScopeWrite Scope = "write"
	// ScopeRead reaches only the routes that a reader may call.
	ScopeRead Scope = "read"
)

func (sc Scope) valid() bool { return sc == ScopeWrite || sc == ScopeRead }

// session is what the Mixer keeps of a browser session.
type session struct {
	End   time.Time
	Scope Scope
	// Subject names who holds the session in the audit trail. It is empty for
	// a session made from the API token, which the trail names "api".
	Subject string
}

// storedSession is a session in the bucket, when it is not a plain session
// of the API token.
type storedSession struct {
	End     int64  `json:"end"`
	Scope   Scope  `json:"scope"`
	Subject string `json:"subject,omitempty"`
}

// encodeSession writes a session for the bucket. A session of the API token
// stays the decimal end time, which every Mixer of a cluster reads. Any other
// session is JSON: a Mixer without scopes cannot read it and refuses it,
// instead of taking a reader for a writer.
func encodeSession(sess session) ([]byte, error) {
	if sess.Scope == ScopeWrite && sess.Subject == "" {
		return []byte(strconv.FormatInt(sess.End.UnixNano(), 10)), nil
	}
	return json.Marshal(storedSession{End: sess.End.UnixNano(), Scope: sess.Scope, Subject: sess.Subject})
}

// decodeSession reads a session from the bucket. A value with an unknown
// scope is refused.
func decodeSession(value []byte) (session, bool) {
	if n, err := strconv.ParseInt(string(value), 10, 64); err == nil {
		return session{End: time.Unix(0, n), Scope: ScopeWrite}, true
	}
	var st storedSession
	if err := json.Unmarshal(value, &st); err != nil || !st.Scope.valid() {
		return session{}, false
	}
	return session{End: time.Unix(0, st.End), Scope: st.Scope, Subject: st.Subject}, true
}

// sessionStore keeps the browser sessions in a bucket. A Mixer that is given
// the shared bucket (WithSessionBucket) accepts every session that a Mixer of
// the same bus started, and a session outlives a restart. Without it, the
// sessions are in memory and live on this Mixer only.
//
// The key of a session is the SHA-256 of its id, so the bucket never holds a
// value that a browser could present. The value is when the session ends.
type sessionStore struct {
	bucket  kvstore.Bucket
	timeout time.Duration
	now     func() time.Time

	// seen are the sessions this Mixer read or wrote, by key. They are used
	// only when the bucket cannot be read, so that a bus that stalls for a
	// moment does not send every operator back to sign in.
	mu   sync.Mutex
	seen map[string]session
}

func newSessionStore(bucket kvstore.Bucket, timeout time.Duration) *sessionStore {
	if timeout <= 0 {
		timeout = defaultSessionTimeout
	}
	return &sessionStore{bucket: bucket, timeout: timeout, now: time.Now, seen: map[string]session{}}
}

// readIDPrefix starts the id of a read session, and readKeyPrefix its key in
// the bucket, so the read sessions are counted from their keys alone. The
// scope itself is in the value: a forged prefix names a key that does not
// exist.
const (
	readIDPrefix  = "r-"
	readKeyPrefix = "r."
)

func sessionKey(id string) string {
	sum := sha256.Sum256([]byte(id))
	if strings.HasPrefix(id, readIDPrefix) {
		return readKeyPrefix + hex.EncodeToString(sum[:])
	}
	return hex.EncodeToString(sum[:])
}

// countRead counts the read sessions in the bucket. The bucket drops a
// session at the end of its life, so every key is a live session, or one that
// ends within the bucket's precision.
func (ss *sessionStore) countRead(ctx context.Context) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, ss.timeout)
	defer cancel()
	keys, err := ss.bucket.Keys(ctx, readKeyPrefix)
	return len(keys), err
}

// remember keeps a session that the bucket confirmed, and drops the ones that
// ended. With a zero end it forgets the session.
func (ss *sessionStore) remember(key string, sess session) {
	ss.mu.Lock()
	defer ss.mu.Unlock()
	now := ss.now()
	for k, e := range ss.seen {
		if now.After(e.End) {
			delete(ss.seen, k)
		}
	}
	if sess.End.IsZero() {
		delete(ss.seen, key)
		return
	}
	ss.seen[key] = sess
}

// create starts a session.
func (ss *sessionStore) create(ctx context.Context, id string, sess session) error {
	value, err := encodeSession(sess)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, ss.timeout)
	defer cancel()
	key := sessionKey(id)
	if _, err := ss.bucket.Put(ctx, key, value); err != nil {
		return err
	}
	ss.remember(key, sess)
	return nil
}

// live returns the session id when it has not ended. When the bucket cannot be
// read it answers from the sessions this Mixer saw.
func (ss *sessionStore) live(ctx context.Context, id string) (session, bool) {
	request := ctx
	ctx, cancel := context.WithTimeout(ctx, ss.timeout)
	defer cancel()
	key := sessionKey(id)
	value, _, err := ss.bucket.Get(ctx, key)
	switch {
	case err == nil:
		sess, ok := decodeSession(value)
		if !ok || ss.now().After(sess.End) {
			ss.remember(key, session{})
			return session{}, false
		}
		ss.remember(key, sess)
		return sess, true
	case kvstore.IsNotFound(err):
		ss.remember(key, session{})
		return session{}, false
	default:
		// A request that ended first, such as a page the browser left,
		// cancels the read: the bucket is not at fault, and says nothing.
		if request.Err() == nil {
			slog.Warn("The session bucket cannot be read: the sessions this Mixer saw still count until they end", "error", err)
		}
		ss.mu.Lock()
		defer ss.mu.Unlock()
		sess, ok := ss.seen[key]
		if !ok || ss.now().After(sess.End) {
			return session{}, false
		}
		return sess, true
	}
}

// end ends the session id, and reports whether it was live.
func (ss *sessionStore) end(ctx context.Context, id string) (bool, error) {
	_, wasLive := ss.live(ctx, id)
	ctx, cancel := context.WithTimeout(ctx, ss.timeout)
	defer cancel()
	key := sessionKey(id)
	ss.remember(key, session{})
	if err := ss.bucket.Delete(ctx, key, 0); err != nil && !kvstore.IsNotFound(err) {
		return wasLive, err
	}
	return wasLive, nil
}

func (s *Server) sessionTTL() time.Duration { return SessionTTL(s.cfg) }

// cookieSecure says whether the session cookie of a response to r carries
// the Secure flag: always with api.session_cookie_secure = "always", else
// when the Mixer itself serves r over TLS.
func (s *Server) cookieSecure(r *http.Request) bool {
	if s.cfg != nil && s.cfg.API.SessionCookieSecure == config.SessionCookieSecureAlways {
		return true
	}
	return r.TLS != nil
}

// SessionTTL is how long a browser session lasts with cfg: api.session_ttl,
// or eight hours when it is not set or does not parse.
func SessionTTL(cfg *config.MixerConfig) time.Duration {
	if cfg != nil {
		if d, err := time.ParseDuration(cfg.API.SessionTTL); err == nil && d > 0 {
			return d
		}
	}
	return defaultSessionTTL
}

// WithSessionBucket keeps the browser sessions in bucket, which every Mixer of
// the bus shares, and bounds each read and write of it by timeout. Without
// it, the sessions are in memory and live on this Mixer only.
func (s *Server) WithSessionBucket(bucket kvstore.Bucket, timeout time.Duration) *Server {
	s.sessions = newSessionStore(bucket, timeout)
	return s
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
//	@Failure		429		{string}	string	"too many sign-in attempts; Retry-After says when to try again"
//	@Router			/session [post]
func (s *Server) handleSessionCreate(w http.ResponseWriter, r *http.Request) {
	if !s.admitSignin(w, r) {
		return
	}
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
	if err := s.startSession(w, r, "", ScopeWrite); err != nil {
		var refused *SessionError
		if errors.As(err, &refused) {
			http.Error(w, refused.Error(), refused.Status)
			return
		}
		http.Error(w, "cannot make a session", http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// admitSignin counts a sign-in attempt against api.signin_limit and
// api.signin_limit_per_address. Past either it answers 429 and returns false,
// before the token is read. The trail gets one record for each limit when
// its refusals start in a window, and one with their count once that window
// has passed: a flood of attempts cannot make the trail grow by one record
// each.
func (s *Server) admitSignin(w http.ResponseWriter, r *http.Request) bool {
	if s.signin == nil {
		return true
	}
	header := ""
	if s.cfg != nil {
		header = s.cfg.API.ClientAddressHeader
	}
	d := s.signin.admit(clientAddress(r, header))
	for by, n := range d.closed {
		s.emit(r.Context(), record.Event{Type: "access", Action: "session.create", Object: "api", Outcome: "refused",
			Reason: "too many sign-in attempts", Attrs: map[string]string{"limit": by, "refused": strconv.Itoa(n)}})
	}
	if d.refusedBy == "" {
		return true
	}
	if d.first {
		slog.Warn("Sign-in attempts are refused until the window ends", "flux.limit", d.refusedBy, "flux.retry_after", d.retryAfter.String())
		s.emit(r.Context(), record.Event{Type: "access", Action: "session.create", Object: "api", Outcome: "refused",
			Reason: "too many sign-in attempts; the refusals of this window are counted in one later record", Attrs: map[string]string{"limit": d.refusedBy}})
	}
	w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(d.retryAfter.Seconds()))))
	http.Error(w, "too many sign-in attempts; try again later", http.StatusTooManyRequests)
	return false
}

// newSigninLimitFor builds the sign-in limit of cfg. A configuration that
// LoadMixer refused never reaches here; a hand-built one with no interval
// that parses gets no limit.
func newSigninLimitFor(cfg *config.MixerConfig, now func() time.Time) *signinLimit {
	if cfg == nil {
		return nil
	}
	window, err := time.ParseDuration(cfg.API.SigninLimitInterval)
	if err != nil || window <= 0 {
		return nil
	}
	return newSigninLimit(window, cfg.API.SigninLimit, cfg.API.SigninLimitPerAddress, now)
}

// sessionRefKey carries the reference of the session of a request.
type sessionRefKey struct{}

// sessionRef is a short reference to a session for the audit trail: the
// start of the hash that the session bucket keys it by. It tells two
// sessions apart and cannot be turned back into the session ID.
func sessionRef(id string) string {
	if id == "" {
		return ""
	}
	return sessionKey(id)[:sessionRefLen]
}

// sessionRefLen is how many hex digits of the hash a reference keeps.
const sessionRefLen = 12

// withSessionAttrs adds to attrs the attributes that say a browser session
// made the request: auth "session" and the reference of the session. A
// request with the bearer token gets neither. attrs itself is not changed.
func withSessionAttrs(ctx context.Context, attrs map[string]string) map[string]string {
	ref, _ := ctx.Value(sessionRefKey{}).(string)
	if ref == "" {
		return attrs
	}
	out := make(map[string]string, len(attrs)+2)
	for k, v := range attrs {
		out[k] = v
	}
	out["auth"] = "session"
	out["session"] = ref
	return out
}

// SessionError is a session that could not be started, with the HTTP status
// that says why.
type SessionError struct {
	Status int
	Reason string
}

func (e *SessionError) Error() string { return e.Reason }

// startSession starts a session of scope for subject and sets its cookie on w.
// An empty subject is the API token. The audit trail records the start, with
// the subject as its actor.
func (s *Server) startSession(w http.ResponseWriter, r *http.Request, subject string, scope Scope) error {
	if !scope.valid() {
		return &SessionError{Status: http.StatusBadRequest, Reason: "the scope of a session is read or write"}
	}
	if len(subject) > maxSubject || strings.ContainsFunc(subject, unicode.IsControl) {
		return &SessionError{Status: http.StatusBadRequest, Reason: "the subject of a session is at most 256 bytes, with no control character"}
	}
	if scope == ScopeRead && s.cfg != nil && s.cfg.API.MaxReadSessions > 0 {
		n, err := s.sessions.countRead(r.Context())
		if err != nil {
			slog.Error("The read sessions could not be counted", "error", err)
			return &SessionError{Status: http.StatusServiceUnavailable, Reason: "cannot count the read sessions: the session bucket cannot be read"}
		}
		if n >= s.cfg.API.MaxReadSessions {
			slog.Warn("A read session was refused: the Mixer holds as many as api.max_read_sessions allows", "max", s.cfg.API.MaxReadSessions)
			return &SessionError{Status: http.StatusServiceUnavailable, Reason: "the Mixer holds as many read sessions as it allows; try again later"}
		}
	}
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return err
	}
	id := hex.EncodeToString(raw)
	if scope == ScopeRead {
		id = readIDPrefix + id
	}
	ttl := s.sessionTTL()
	sess := session{End: s.sessions.now().Add(ttl), Scope: scope, Subject: subject}
	if err := s.sessions.create(r.Context(), id, sess); err != nil {
		slog.Error("A session could not be kept", "error", err)
		return &SessionError{Status: http.StatusServiceUnavailable, Reason: "cannot keep the session: the session bucket cannot be written"}
	}
	http.SetCookie(w, &http.Cookie{
		Name: sessionCookie, Value: id, Path: "/", HttpOnly: true,
		SameSite: http.SameSiteStrictMode, Secure: s.cookieSecure(r), MaxAge: int(ttl.Seconds()),
	})
	s.emit(withSession(r.Context(), sess, id), record.Event{Type: "access", Action: "session.create", Object: "api", Outcome: "ok",
		Attrs: map[string]string{"scope": string(scope)}})
	return nil
}

// StartSession starts a browser session for subject with scope, and sets its
// cookie on w, as POST /api/v1/session does with the API token. An extension
// calls it from a route that has proved who the caller is (AuthOwn). Every
// action of the session is recorded in the audit trail with subject as its
// actor. Nothing else carries the subject: the Mixer writes it in no log line,
// no metric and no response.
func (s *Server) StartSession(w http.ResponseWriter, r *http.Request, subject string, scope Scope) error {
	if subject == "" {
		return &SessionError{Status: http.StatusBadRequest, Reason: "a session started by an extension names its subject"}
	}
	return s.startSession(w, r, subject, scope)
}

// ReadSessions counts the read sessions that are live now, as the cap of
// api.max_read_sessions counts them.
func (s *Server) ReadSessions(ctx context.Context) (int, error) {
	return s.sessions.countRead(ctx)
}

// SessionStatus answers GET /api/v1/session. It never carries the subject.
type SessionStatus struct {
	Active bool `json:"active"`
	// Scope is "read" or "write", and is absent when there is no session.
	Scope Scope `json:"scope,omitempty" enums:"read,write"`
}

// handleSessionCheck answers whether the caller holds a live session, and its
// scope, with 200 either way, so a page can ask before it shows a sign-in form.
//
//	@Summary		Is there a live session
//	@Description	Answers {"active": true, "scope": "read" or "write"} when the cookie names a live session and {"active": false} otherwise, with 200 either way and no credentials. A read session reaches only the routes that a reader may call.
//	@Tags			session
//	@Produce		json
//	@Success		200	{object}	SessionStatus
//	@Router			/session [get]
func (s *Server) handleSessionCheck(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	st := SessionStatus{}
	if sess, ok := s.liveSession(r); ok {
		st = SessionStatus{Active: true, Scope: sess.Scope}
	}
	_ = json.NewEncoder(w).Encode(st)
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
	sess, live := s.liveSession(r)
	if live && !hasConsoleHeader(r) {
		s.refuseWithoutHeader(w, r, sess)
		return
	}
	if c, err := r.Cookie(sessionCookie); err == nil && c.Value != "" {
		ctx := r.Context()
		if live {
			ctx = withSession(ctx, sess, c.Value)
		}
		existed, err := s.sessions.end(ctx, c.Value)
		if err != nil {
			// The cookie is cleared below, and the session ends at its time.
			slog.Error("A session could not be ended in the session bucket", "error", err)
		}
		if existed {
			s.emit(ctx, record.Event{Type: "access", Action: "session.end", Object: "api", Outcome: "ok"})
		}
	}
	http.SetCookie(w, &http.Cookie{
		Name: sessionCookie, Value: "", Path: "/", HttpOnly: true,
		SameSite: http.SameSiteStrictMode, Secure: s.cookieSecure(r), MaxAge: -1,
	})
	w.WriteHeader(http.StatusNoContent)
}

// liveSession returns the session that the request carries, when it has not
// ended.
func (s *Server) liveSession(r *http.Request) (session, bool) {
	c, err := r.Cookie(sessionCookie)
	if err != nil || c.Value == "" {
		return session{}, false
	}
	return s.sessions.live(r.Context(), c.Value)
}

type sessionCtxKey struct{}

// withSession marks ctx as a request of sess. The audit trail names the
// subject of the session as the actor.
func withSession(ctx context.Context, sess session, id string) context.Context {
	ctx = context.WithValue(ctx, sessionCtxKey{}, sess)
	ctx = context.WithValue(ctx, sessionRefKey{}, sessionRef(id))
	if sess.Subject != "" {
		ctx = context.WithValue(ctx, actorKey{}, sess.Subject)
	}
	return ctx
}

// SessionScope returns the scope of the browser session that a request was
// authenticated by. It answers false for the API token and for a route that
// does not take a session. An extension that calls the API in process (the
// API of ExtensionDeps, past authentication) checks it first, so that a reader
// cannot write through the extension.
func SessionScope(ctx context.Context) (Scope, bool) {
	sess, ok := ctx.Value(sessionCtxKey{}).(session)
	return sess.Scope, ok
}

// SessionRef returns the reference of the browser session that a request was
// authenticated by, the one the audit trail names. It is a short hash, never
// the session id, and it answers "" for the API token. An extension uses it
// to tell sessions apart, for instance to limit how often each may call a
// route.
func SessionRef(ctx context.Context) string {
	ref, _ := ctx.Value(sessionRefKey{}).(string)
	return ref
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

// refuseWithoutHeader refuses a write sent with a session cookie and no
// console header. The refusal is recorded in the audit trail, except for a
// read session, as sessionAuth says.
func (s *Server) refuseWithoutHeader(w http.ResponseWriter, r *http.Request, sess session) {
	if sess.Scope != ScopeRead {
		s.emit(r.Context(), record.Event{Type: "access", Action: "session.write", Object: r.Method + " " + r.URL.Path,
			Outcome: "refused", Reason: "no " + ConsoleHeader + " header"})
	}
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
// ConsoleHeader. A read session reaches only the requests that readable
// accepts.
//
// A refusal of a read session is not recorded in the audit trail: a reader
// may be anyone who signed in, and a record for each refusal would let them
// fill the trail.
//
// A read session that asks for a path outside the API that the Mixer does
// not serve gets the answer a token gets, 404, not 403: a browser asks for
// /favicon.ico on its own, and a 403 there reads as a refusal. unrouted
// reports such a request and returns the handler of that answer; nil checks
// nothing.
func (s *Server) sessionAuth(next http.Handler, readable func(*http.Request) bool, unrouted func(*http.Request) (http.Handler, bool)) http.Handler {
	bearer := s.authMiddleware(next)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if sess, ok := s.liveSession(r); ok && !s.hasValidBearer(r) {
			if changesState(r.Method) && !hasConsoleHeader(r) {
				s.refuseWithoutHeader(w, r, sess)
				return
			}
			if sess.Scope != ScopeWrite && (readable == nil || !readable(r)) {
				if unrouted != nil {
					if h, ok := unrouted(r); ok {
						h.ServeHTTP(w, r)
						return
					}
				}
				http.Error(w, "this session can only read, and this route is not open to a reader", http.StatusForbidden)
				return
			}
			if sess.Scope == ScopeRead {
				limit := s.readSessionMaxRequests()
				release, ok := s.inflight.acquire(sessionCookieValue(r), limit)
				if !ok {
					if n, log := s.inflightRefusals.note(time.Now(), inflightRefusalLogEvery); log {
						slog.Warn("Read sessions were refused: each had as many requests open as api.read_session_max_requests allows",
							"flux.limit", limit, "flux.refused", n)
					}
					w.Header().Set("Retry-After", "1")
					http.Error(w, "this session has as many requests open as the Mixer allows", http.StatusTooManyRequests)
					return
				}
				defer release()
			}
			next.ServeHTTP(w, r.WithContext(withSession(r.Context(), sess, sessionCookieValue(r))))
			return
		}
		bearer.ServeHTTP(w, r)
	})
}

func sessionCookieValue(r *http.Request) string {
	c, err := r.Cookie(sessionCookie)
	if err != nil {
		return ""
	}
	return c.Value
}

func (s *Server) readSessionMaxRequests() int {
	if s.cfg == nil {
		return 0
	}
	return s.cfg.API.ReadSessionMaxRequests
}

// inflightRefusalLogEvery is how often the refusals of the in-flight cap
// are logged at most. A reader can send many requests at once, and a line for
// each would fill the log.
const inflightRefusalLogEvery = time.Minute

// refusalCount counts refusals for a log that names them at most once each
// interval: the first refusal is logged at once, and a later line gives the
// count since the line before it.
type refusalCount struct {
	mu     sync.Mutex
	logged time.Time
	count  int
}

// note counts one refusal at now. It returns the count to log, and false
// while the last line is less than every old.
func (c *refusalCount) note(now time.Time, every time.Duration) (int, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.count++
	if !c.logged.IsZero() && now.Sub(c.logged) < every {
		return 0, false
	}
	n := c.count
	c.count, c.logged = 0, now
	return n, true
}

// inflight counts the requests that each read session has open on this
// Mixer, by the key of the session.
type inflight struct {
	mu   sync.Mutex
	open map[string]int
}

// acquire takes a place for one request of session id, unless it already has
// max open. A max of 0 or less sets no cap. release gives the place back.
func (f *inflight) acquire(id string, max int) (release func(), ok bool) {
	if max <= 0 {
		return func() {}, true
	}
	key := sessionKey(id)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.open == nil {
		f.open = map[string]int{}
	}
	if f.open[key] >= max {
		return nil, false
	}
	f.open[key]++
	return func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.open[key]--; f.open[key] <= 0 {
			delete(f.open, key)
		}
	}, true
}
