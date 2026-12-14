// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"log/slog"
	"net/http"
	"sort"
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
	Log  *slog.Logger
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
	deps := ExtensionDeps{Bus: s.ctrlNC, Specs: s.specs, API: api, Emit: s.emit, Log: slog.Default()}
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
				h = s.sessionAuth(rt.Handler)
			default:
				h = s.authMiddleware(rt.Handler)
			}
			mux.Handle(rt.Pattern, h)
			slog.Debug("api: extension route", "extension", name, "pattern", rt.Pattern)
		}
	}
}
