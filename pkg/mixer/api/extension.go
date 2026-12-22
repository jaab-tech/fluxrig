// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"sync"

	"github.com/nats-io/nats.go"

	"github.com/jaab-tech/fluxrig/pkg/manager"
	"github.com/jaab-tech/fluxrig/pkg/record"
)

// AuthMode says how a route of an extension authenticates its caller.
type AuthMode int

const (
	// AuthToken requires "Authorization: Bearer <api.auth_token>", as every
	// route of the API does.
	AuthToken AuthMode = iota
	// AuthSession accepts the bearer token, or the session cookie that
	// POST /api/v1/session sets. A browser's event stream cannot send a
	// header, so a route that a browser reads takes this mode.
	AuthSession
	// AuthNone takes no credentials. Only for files that carry no data, such
	// as the page and the scripts of a console.
	AuthNone
	// AuthOwn leaves the check to the handler, for a caller that proves
	// itself another way, such as a signed assertion.
	AuthOwn
)

// Route is one route of an extension.
type Route struct {
	// Pattern is a net/http ServeMux pattern, such as "GET /console/api/runs".
	Pattern string
	Auth    AuthMode
	Handler http.Handler
	// Read lets a read session call a route that takes AuthSession. Without
	// it, a read session gets 403 and only the API token or a write session
	// reaches the route. A route that reads the audit trail must not set it.
	Read bool
}

// ExtensionDeps is what the Mixer gives an extension.
type ExtensionDeps struct {
	// Bus is the Mixer's connection to the bus.
	Bus *nats.Conn
	// Specs is the store of protocol specs.
	Specs manager.Manager
	// API is the Mixer's own API, past its authentication. An extension
	// calls it in process to reuse what a route already does, such as the
	// verified read of the audit trail and the access record it writes.
	API http.Handler
	// Emit records an event in the audit trail. A nil Emit records nothing.
	Emit func(ctx context.Context, ev record.Event)
	// TelemetrySubject is the subject prefix that the Racks and the Mixer
	// publish their logs, metrics and spans under (telemetry.base_subject).
	// It is empty when the Mixer has no configuration.
	TelemetrySubject string
	Log              *slog.Logger
	// StartSession starts a browser session for subject with scope and sets
	// its cookie on w, as POST /api/v1/session does with the API token. Call it
	// from a route that has proved who the caller is (AuthOwn). The audit
	// trail names subject as the actor of every action of the session, and
	// nothing else carries it: no log line, no metric, no response. It
	// returns a *SessionError when the session is refused.
	StartSession func(w http.ResponseWriter, r *http.Request, subject string, scope Scope) error
	// ReadSessions counts the read sessions that are live now, the number
	// api.max_read_sessions caps. An extension reports it in its own
	// statistics; it learns no subject from it.
	ReadSessions func(ctx context.Context) (int, error)
}

// Extension returns the routes an extension serves.
type Extension func(deps ExtensionDeps) []Route

var (
	extMu      sync.Mutex
	extensions = map[string]Extension{}
)

// RegisterExtension adds an extension to every Mixer API built after it. A
// package registers its extension from init, as a gear package registers its
// gears. The name only identifies it in logs.
func RegisterExtension(name string, ext Extension) {
	extMu.Lock()
	defer extMu.Unlock()
	extensions[name] = ext
}

func registeredExtensions() []string {
	extMu.Lock()
	defer extMu.Unlock()
	names := make([]string, 0, len(extensions))
	for n := range extensions {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// mountExtensions adds the routes of every registered extension to mux, each
// behind its own authentication. api is the Mixer's API past authentication.
func (s *Server) mountExtensions(mux *http.ServeMux, api http.Handler) {
	deps := ExtensionDeps{Bus: s.ctrlNC, Specs: s.specs, API: api, Emit: s.emit, Log: slog.Default(), StartSession: s.StartSession, ReadSessions: s.ReadSessions}
	if s.cfg != nil {
		deps.TelemetrySubject = strings.TrimSuffix(s.cfg.Telemetry.BaseSubject, ".")
	}
	for _, name := range registeredExtensions() {
		extMu.Lock()
		ext := extensions[name]
		extMu.Unlock()
		for _, rt := range ext(deps) {
			var h http.Handler
			switch rt.Auth {
			case AuthNone, AuthOwn:
				h = rt.Handler
			case AuthSession:
				read := rt.Read
				h = s.sessionAuth(rt.Handler, func(*http.Request) bool { return read }, nil)
			default:
				h = s.authMiddleware(rt.Handler)
			}
			mux.Handle(rt.Pattern, h)
			slog.Debug("api: extension route", "extension", name, "pattern", rt.Pattern)
		}
	}
}
