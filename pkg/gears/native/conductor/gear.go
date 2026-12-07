// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

// Package conductor implements the transaction switching gear: it routes each
// structured request across named output ports via a composable destination
// tree, correlates the reply through the valet engine, and surfaces every
// abnormal outcome on the error port without ever authoring a message itself.
//
// Ports (all wired in the scenario):
//
//	in           requests to route
//	in_reply     structured replies to match
//	out_<name>   one per destination (uplink leg or peer conductor)
//	out_response matched, restored responses toward the origin
//	error        abnormal outcomes: the ORIGINAL message annotated with
//	             error.reason (no_route | no_destination | no_key | timeout |
//	             unmatched_reply | invalid_origin); a downstream gear authors
//	             any decline.
//
// Port names use underscores, never dots: a dot in a wire endpoint separates
// rack / gear / port levels, so a port name must not contain one.
package conductor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jaab-tech/fluxrig/pkg/ctrl"
	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/sdk"
	"github.com/jaab-tech/fluxrig/pkg/valet"
)

// error.reason values emitted on the error port.
const (
	reasonNoRoute        = "no_route"
	reasonNoDestination  = "no_destination"
	reasonNoKey          = "no_key"
	reasonTimeout        = "timeout"
	reasonUnmatchedReply = "unmatched_reply"
	reasonInvalidOrigin  = "invalid_origin"
	reasonOverloaded     = "overloaded"
)

const (
	portResponse = "out_response"
	portError    = "error"

	// metaOrigin is the in-band origin stamp: a conductor with a configured
	// origin marks every routed request with its own name, so a peer that
	// serves the request knows to return the finished response on
	// out_response_<origin>.
	metaOrigin = "conductor.origin"
)

// maxConcurrentExpiryEmits caps how many timed-out tickets may be published on
// the error port at once. valet fires each expiry on its own timer goroutine,
// and the emit is a blocking bus publish; a scheme outage can time out every
// in-flight ticket at nearly the same instant. Without a cap that becomes a
// burst of concurrent blocking publishes. Excess expiry goroutines park on the
// semaphore (cheap) instead of all hitting the bus together.
const maxConcurrentExpiryEmits = 32

// originPattern bounds a peer Conductor's origin stamp to characters safe as
// part of an output port name. out_response_<origin> becomes a literal wire
// subject segment (flux.msg.<rack>.<gear>.<port>), and a dot there would be
// read as a rack/gear/port separator instead of part of the port name itself
// (see the package doc comment: "a port name must not contain one"). Letters,
// digits, hyphen and underscore only, matched in full.
var originPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)

// Gear is the conductor. It implements sdk.PortedGear: requests arrive on
// "in", replies on "in_reply", and every result leaves through the emitter.
type Gear struct {
	logger  *slog.Logger
	emitter sdk.PortEmitter

	origin     string
	corrKey    []string
	parkFields []string
	routes     []*route
	engine     *valet.Engine

	// knownOrigins is the configured allowlist of peer Conductor names this
	// gear will route a reply back to. Empty (unconfigured) keeps the
	// pre-allowlist behavior of accepting any origin that passes the format
	// check alone; a scenario opts into the stricter check by naming its
	// actual peers.
	knownOrigins map[string]bool

	// availability reports whether an output port may receive traffic.
	// Ports whose terminus is a local I/O gear follow that gear's link-state
	// (down until the socket reports up); everything else falls back to the
	// base predicate (accept-all, or a test override set before Init).
	availability func(port string) bool

	// linkStates tracks socket state per output port bound to a local I/O
	// gear. Written only during Init; values flip atomically afterwards.
	linkStates map[string]*atomic.Bool
	linkSubs   []linkSub

	// clock is injected into the valet engine when set before Init (tests).
	clock valet.Clock

	// expireSem bounds concurrent error-port emissions from expiry callbacks.
	expireSem chan struct{}

	// metrics counts every outcome and records the round trip of matched
	// replies. Nil before Init.
	metrics *metrics
}

// linkSub couples a control-plane link-state subscription to the port state
// it drives.
type linkSub struct {
	port string
	gear string
	ch   <-chan ctrl.Command
	st   *atomic.Bool
}

// New creates an unconfigured conductor gear.
func New() *Gear { return &Gear{} }

var _ sdk.PortedGear = (*Gear)(nil)

// Init parses configuration and builds the valet engine.
func (g *Gear) Init(ctx sdk.GearContext) error {
	g.logger = ctx.Logger().With("type", "conductor")
	g.emitter = ctx.Emitter()
	g.expireSem = make(chan struct{}, maxConcurrentExpiryEmits)
	g.metrics = newMetrics(ctx.GearName())
	cfg := ctx.Config()

	// Optional mesh identity: enables peer response routing.
	if o, ok := cfg["origin"].(string); ok {
		g.origin = o
	}

	// Optional allowlist of peer Conductor names this gear will route a
	// reply back to, by the origin stamp a request arrived with. Left
	// unconfigured, only the format check in responsePortFor applies.
	if rawPeers, ok := cfg["known_origins"].([]any); ok {
		g.knownOrigins = make(map[string]bool, len(rawPeers))
		for _, p := range rawPeers {
			if s, ok := p.(string); ok && s != "" {
				g.knownOrigins[s] = true
			}
		}
	}

	// Correlation key tuple (never a single wrapping counter).
	rawKey, ok := cfg["correlation_key"].([]any)
	if !ok || len(rawKey) == 0 {
		return fmt.Errorf("conductor: correlation_key (list of field ids) is required")
	}
	for _, kv := range rawKey {
		s, ok := kv.(string)
		if !ok || s == "" {
			return fmt.Errorf("conductor: correlation_key entries must be field id strings")
		}
		g.corrKey = append(g.corrKey, s)
	}

	// Optional parking overlay: fields kept off the outbound leg and restored
	// on the reply from the retained original request.
	if rawPark, ok := cfg["park_fields"].([]any); ok {
		for _, pv := range rawPark {
			s, ok := pv.(string)
			if !ok || s == "" {
				return fmt.Errorf("conductor: park_fields entries must be field id strings")
			}
			g.parkFields = append(g.parkFields, s)
		}
	}

	// Routing table.
	routes, err := parseRoutes(cfg["routes"])
	if err != nil {
		return fmt.Errorf("conductor: %w", err)
	}
	g.routes = routes

	// Valet engine (ticket store).
	vcfg := valet.Config{Clock: g.clock, Logger: g.logger, OnExpire: g.onExpire}
	if vm, ok := cfg["valet"].(map[string]any); ok {
		if store, ok := vm["store"].(string); ok && store != "" && store != "memory" {
			return fmt.Errorf("conductor: valet store %q is not implemented yet (only \"memory\")", store)
		}
		ttl, derr := parseDuration(vm, "default_ttl")
		if derr != nil {
			return fmt.Errorf("conductor: valet: %w", derr)
		}
		if ttl != 0 {
			vcfg.DefaultTTL = ttl
		}
		retain, derr := parseDuration(vm, "retain_after_close")
		if derr != nil {
			return fmt.Errorf("conductor: valet: %w", derr)
		}
		if retain != 0 {
			vcfg.RetainAfterClose = retain
		}
		if raw, ok := vm["max_in_flight"]; ok {
			mif, ok := asInt(raw)
			if !ok || mif < 0 {
				return fmt.Errorf("conductor: valet.max_in_flight must be a non-negative integer")
			}
			vcfg.MaxInFlight = mif
		}
	}
	engine, err := valet.New(vcfg)
	if err != nil {
		return fmt.Errorf("conductor: %w", err)
	}
	g.engine = engine

	// Availability sensing: ports whose terminus is a local I/O gear (from the
	// runtime's wire-graph walk) follow that gear's link-state, published on
	// the control plane at link.<gear>. Subscriptions are opened here, during
	// Init, so no transition can be missed: every gear's Init completes before
	// any gear's Start opens a socket. Consumption begins in Start.
	base := g.availability
	if base == nil {
		base = func(string) bool { return true }
	}
	g.linkStates = make(map[string]*atomic.Bool)
	if bp, ok := ctx.(sdk.BindingsProvider); ok {
		if cp, ok := ctx.ControlPlane().(ctrl.ControlPlane); ok && cp != nil {
			for port, binding := range bp.Bindings() {
				if binding.Kind != sdk.BindingIO {
					continue
				}
				ch, err := cp.Subscribe("link." + binding.Gear)
				if err != nil {
					g.logger.Warn("link-state subscribe failed; port stays outcome-sensed",
						"port", port, "gear", binding.Gear, "error", err)
					continue
				}
				st := &atomic.Bool{} // down until the socket reports up
				g.linkStates[port] = st
				g.linkSubs = append(g.linkSubs, linkSub{port: port, gear: binding.Gear, ch: ch, st: st})
			}
		}
	}
	g.availability = func(port string) bool {
		if st, ok := g.linkStates[port]; ok {
			return st.Load()
		}
		return base(port)
	}
	return nil
}

func parseDuration(m map[string]any, key string) (time.Duration, error) {
	v, ok := m[key]
	if !ok {
		return 0, nil
	}
	s, ok := v.(string)
	if !ok {
		return 0, fmt.Errorf("%s must be a duration string", key)
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	return d, nil
}

// Start launches the link-state consumers (expiry timers already run inside
// the valet engine). Events published between a socket's Start and this Start
// buffer in the subscription channels opened during Init.
func (g *Gear) Start(ctx context.Context, emit func(*fluxmsg.FluxMsg)) error {
	for _, sub := range g.linkSubs {
		sub := sub
		go func() {
			for cmd := range sub.ch {
				up := cmd.Cmd == "conn.up"
				sub.st.Store(up)
				g.logger.Info("destination link state", "port", sub.port, "gear", sub.gear, "up", up)
			}
		}()
	}
	return nil
}

// Process satisfies NativeGear for callers that do not use ported delivery;
// it treats the message as a request arriving on "in".
func (g *Gear) Process(ctx context.Context, msg *fluxmsg.FluxMsg) (*fluxmsg.FluxMsg, error) {
	return nil, g.ProcessPort(ctx, "in", msg)
}

// ProcessPort dispatches by arrival port: the port tells the gear the
// message's role, no payload inspection needed.
func (g *Gear) ProcessPort(ctx context.Context, port string, msg *fluxmsg.FluxMsg) error {
	switch port {
	case "in":
		return g.handleRequest(ctx, msg)
	case "in_reply":
		return g.handleReply(ctx, msg)
	default:
		return fmt.Errorf("conductor: unexpected input port %q", port)
	}
}

// handleRequest routes one structured request.
func (g *Gear) handleRequest(ctx context.Context, msg *fluxmsg.FluxMsg) error {
	key, err := g.buildKey(msg)
	if err != nil {
		g.metrics.request(ctx, outcomeNoKey)
		g.emitError(msg, reasonNoKey, "error", err)
		return nil
	}

	rt := g.matchRoute(msg)
	if rt == nil {
		g.metrics.request(ctx, outcomeNoRoute)
		g.emitError(msg, reasonNoRoute)
		return nil
	}

	// Snapshot in-flight counts once (one engine-lock acquisition) rather than
	// per leaf, and only when the tree actually balances by load.
	load := func(string) int { return 0 }
	if rt.needsLoad {
		counts := g.engine.InFlightSnapshot(rt.leaves)
		load = func(port string) int { return counts[port] }
	}
	dest := rt.tree.pick(selection{
		available: g.availability,
		load:      load,
	})
	if dest == "" {
		// Nothing available anywhere in the tree; no ticket is parked.
		g.metrics.request(ctx, outcomeNoDestination)
		g.emitError(msg, reasonNoDestination, "route", rt.name)
		return nil
	}

	// Park before emit so a fast reply can never race an absent ticket. The
	// parked request is an independent clone: the outbound copy is then
	// stripped and origin-stamped, and the retained request stays pristine so
	// a timeout surfaces the original message, not the mutated outbound one.
	parked := cloneMsg(msg)
	res, ticket, err := g.engine.Park(ctx, valet.ParkRequest{
		Key:         key,
		Destination: dest,
		Request:     parked,
		ReturnCtx:   returnContext(msg.Metadata),
	})
	if err != nil {
		// Overload is an expected, handled condition, not a fault: shed the
		// request deterministically instead of routing it to the runtime's
		// error path a second time. The message is the original, unchanged; it
		// never got a ticket, so there is nothing to release.
		if errors.Is(err, valet.ErrOverloaded) {
			g.logger.Warn("in-flight limit reached, shedding request", "route", rt.name, "key", key)
			g.metrics.request(ctx, outcomeOverloaded)
			g.emitError(msg, reasonOverloaded)
			return nil
		}
		return fmt.Errorf("conductor: park: %w", err)
	}

	switch res {
	case valet.Parked:
		g.stripParked(msg)
		// Stamp the outbound request with this conductor's mesh identity so a
		// peer serving it knows where to return the response. Local legs are
		// unaffected: metadata never crosses the external socket.
		if g.origin != "" {
			if msg.Metadata == nil {
				msg.Metadata = make(map[string]string, 1)
			}
			msg.Metadata[metaOrigin] = g.origin
		}
		if errEmit := g.emitter.Emit(dest, msg); errEmit != nil {
			// Park already committed the ticket, but this send never went
			// out. Release it: left open, a redelivery of this same request
			// would hit AttachedOpen below and be absorbed as a harmless
			// duplicate, silently dropping a request nothing ever sent until
			// its TTL finally expires it.
			if errRelease := g.engine.Release(ctx, key); errRelease != nil {
				g.logger.Error("failed to release ticket after a failed emit",
					"key", key, "error", errRelease)
			}
			g.metrics.request(ctx, outcomeEmitFailed)
			return fmt.Errorf("conductor: emit: %w", errEmit)
		}
		g.metrics.request(ctx, outcomeRouted)
		return nil
	case valet.AttachedOpen:
		// Retransmission of an in-flight request: absorb it, the one reply
		// answers both attempts.
		g.logger.Debug("retransmission attached", "key", key, "route", rt.name)
		g.metrics.request(ctx, outcomeAttached)
		return nil
	case valet.ReplayedClosed:
		// Retransmission after redemption: rebuild the finished response from
		// the retained outcome (a fresh clone each time) and send it on the
		// same return path. Cloning keeps concurrent replays from sharing one
		// message and never mutates the retained outcome.
		g.logger.Debug("retained outcome replayed", "key", key, "route", rt.name)
		port, errPort := g.responsePortFor(ticket)
		if errPort != nil {
			g.logger.Warn("rejecting reply on replay: invalid origin", "key", key, "error", errPort)
			g.metrics.request(ctx, outcomeInvalidOrigin)
			g.emitError(msg, reasonInvalidOrigin)
			return nil
		}
		g.metrics.request(ctx, outcomeReplayed)
		return g.emitter.Emit(port, g.finishResponse(ticket, ticket.Outcome))
	default:
		return fmt.Errorf("conductor: unexpected park result %v", res)
	}
}

// handleReply matches one structured reply to its ticket.
func (g *Gear) handleReply(ctx context.Context, msg *fluxmsg.FluxMsg) error {
	key, err := g.buildKey(msg)
	if err != nil {
		g.metrics.reply(ctx, outcomeNoKey)
		g.emitError(msg, reasonUnmatchedReply, "error", err)
		return nil
	}

	ticket, err := g.engine.Redeem(ctx, key, msg)
	if err != nil {
		switch {
		case errors.Is(err, valet.ErrUnmatched):
			g.metrics.reply(ctx, outcomeUnmatched)
			g.emitError(msg, reasonUnmatchedReply)
			return nil
		case errors.Is(err, valet.ErrAlreadyRedeemed):
			g.metrics.reply(ctx, outcomeAlreadyRedeemed)
			g.emitError(msg, reasonUnmatchedReply)
			return nil
		}
		return fmt.Errorf("conductor: redeem: %w", err)
	}
	g.metrics.reply(ctx, outcomeMatched)
	g.metrics.roundTrip(ctx, ticket.Destination, ticket.ParkedAt, ticket.ClosedAt)

	// Check the origin before building anything from the ticket's return
	// context. That context carries the peer-supplied origin stamp,
	// unvalidated (see responsePortFor). finishResponse copies the whole
	// context into the outbound message. The replay branch below already
	// validates first. This function now matches it, so a rejected reply
	// never gets a response built from data that failed validation.
	port, errPort := g.responsePortFor(ticket)
	if errPort != nil {
		g.logger.Warn("rejecting reply: invalid origin", "key", key, "error", errPort)
		g.emitError(msg, reasonInvalidOrigin)
		return nil
	}

	// Build the response on an independent clone: the engine retained `msg`
	// as the ticket outcome, so mutating it here would race a concurrent
	// replay reading that outcome. The clone is what leaves on the wire; the
	// retained outcome stays immutable after Redeem.
	resp := g.finishResponse(ticket, msg)
	return g.emitter.Emit(port, resp)
}

// finishResponse produces the response to return home for a redeemed ticket:
// an independent clone of base with the parked fields restored and the return
// context merged in (the return context wins over reply-side transport
// metadata). Shared by the live reply path and the retained-outcome replay.
func (g *Gear) finishResponse(t *valet.Ticket, base *fluxmsg.FluxMsg) *fluxmsg.FluxMsg {
	resp := cloneMsg(base)
	g.restoreParked(t, resp)
	if len(t.ReturnCtx) > 0 {
		if resp.Metadata == nil {
			resp.Metadata = make(map[string]string, len(t.ReturnCtx))
		}
		for k, v := range t.ReturnCtx {
			resp.Metadata[k] = v
		}
	}
	return resp
}

// responsePortFor picks the return path for a redeemed ticket: requests handed
// off by another conductor (their origin stamp arrived in-band and was parked
// in the return context) go home on out_response_<origin>; everything else on
// the plain response port.
//
// The origin stamp is caller-controlled: it arrives in the request's own
// metadata, set by whoever sent it, never authenticated. Building a port name
// from it unfiltered let a malicious or misconfigured peer choose any string
// it liked as a literal wire subject segment (flux.msg.<rack>.<gear>.<port>) --
// a routing decision the sender should never get to make -- and, since ports
// are lazily created for any name seen, an unbounded source of new ones. An
// origin must now match a safe identifier format, and, when known_origins is
// configured, name an actual expected peer; anything else is an error, not a
// routing decision.
func (g *Gear) responsePortFor(t *valet.Ticket) (string, error) {
	origin := t.ReturnCtx[metaOrigin]
	if origin == "" || origin == g.origin {
		return portResponse, nil
	}
	if !originPattern.MatchString(origin) {
		return "", fmt.Errorf("origin %q is not a valid peer identifier", origin)
	}
	if len(g.knownOrigins) > 0 && !g.knownOrigins[origin] {
		return "", fmt.Errorf("origin %q is not a known peer", origin)
	}
	return portResponse + "_" + origin, nil
}

// onExpire surfaces a timed-out ticket on the error port: the original
// request, annotated, never an authored response.
func (g *Gear) onExpire(t *valet.Ticket) {
	msg := t.Request
	if msg == nil {
		g.logger.Error("ticket expired without a parked request", "key", t.Key)
		return
	}
	if msg.Metadata == nil {
		msg.Metadata = make(map[string]string, len(t.ReturnCtx)+1)
	}
	for k, v := range t.ReturnCtx {
		if _, exists := msg.Metadata[k]; !exists {
			msg.Metadata[k] = v
		}
	}
	msg.Metadata["error.reason"] = reasonTimeout
	g.logOutcome(msg, reasonTimeout, "destination", t.Destination)
	g.metrics.expiry(context.Background(), t.Destination)
	// Bound how many expiry emissions hit the bus concurrently: a mass timeout
	// (e.g. a scheme outage) fires many of these callbacks at once.
	if g.expireSem != nil {
		g.expireSem <- struct{}{}
		defer func() { <-g.expireSem }()
	}
	if err := g.emitter.Emit(portError, msg); err != nil {
		g.logger.Error("timeout emission failed", "key", t.Key, "error", err)
	}
}

// buildKey extracts the correlation tuple from the structured fields. Each
// key entry is resolved with dotted-path semantics, so it may be a codec alias
// ("stan") or a field path ("iso8583.field.11").
func (g *Gear) buildKey(msg *fluxmsg.FluxMsg) (string, error) {
	if msg == nil || msg.Data == nil {
		return "", fmt.Errorf("conductor: message has no structured data")
	}
	parts := make([]string, 0, len(g.corrKey))
	for _, f := range g.corrKey {
		v, ok := msg.Get(f)
		if !ok {
			return "", fmt.Errorf("conductor: correlation field %q missing", f)
		}
		parts = append(parts, sdk.FieldToKeyPart(v))
	}
	return sdk.JoinKeys(parts...), nil
}

func (g *Gear) matchRoute(msg *fluxmsg.FluxMsg) *route {
	for _, r := range g.routes {
		if r.matches(msg) {
			return r
		}
	}
	return nil
}

// stripParked removes the parking-overlay fields from the outbound message;
// the ticket's retained request keeps the originals for restoration. Field
// names are dotted paths (a codec alias or "iso8583.field.N").
func (g *Gear) stripParked(msg *fluxmsg.FluxMsg) {
	if len(g.parkFields) == 0 || msg.Data == nil {
		return
	}
	for _, f := range g.parkFields {
		deletePath(msg.Data, f)
	}
}

// restoreParked reattaches the parked fields onto the reply, from the ticket's
// retained request.
func (g *Gear) restoreParked(t *valet.Ticket, reply *fluxmsg.FluxMsg) {
	if len(g.parkFields) == 0 || t.Request == nil {
		return
	}
	if reply.Data == nil {
		reply.Data = make(map[string]any, len(g.parkFields))
	}
	for _, f := range g.parkFields {
		if v, ok := t.Request.Get(f); ok {
			_ = reply.Set(f, v)
		}
	}
}

// deletePath removes a dotted-path leaf from a nested data structure, pruning
// empty parent maps it leaves behind. Levels may be map[string]any or
// map[any]any (a CBOR/YAML round trip can yield either), mirroring
// FluxMsg.Get/Set, so a parked field under a map[any]any parent is really
// removed from the outbound copy rather than silently left behind.
func deletePath(root map[string]any, path string) {
	deleteNested(root, strings.Split(path, "."))
}

// deleteNested deletes parts[0..] from container (a map[string]any or
// map[any]any) and returns whether container is empty afterwards.
func deleteNested(container any, parts []string) (empty bool) {
	if len(parts) == 1 {
		mapDelete(container, parts[0])
		return mapLen(container) == 0
	}
	child, ok := mapGet(container, parts[0])
	if !ok {
		return mapLen(container) == 0 // path absent; nothing to delete
	}
	if deleteNested(child, parts[1:]) {
		mapDelete(container, parts[0])
	}
	return mapLen(container) == 0
}

func mapGet(container any, key string) (any, bool) {
	switch m := container.(type) {
	case map[string]any:
		v, ok := m[key]
		return v, ok
	case map[any]any:
		v, ok := m[key]
		return v, ok
	default:
		return nil, false
	}
}

func mapDelete(container any, key string) {
	switch m := container.(type) {
	case map[string]any:
		delete(m, key)
	case map[any]any:
		delete(m, key)
	}
}

func mapLen(container any) int {
	switch m := container.(type) {
	case map[string]any:
		return len(m)
	case map[any]any:
		return len(m)
	default:
		return -1 // not a map: never prune
	}
}

// emitError annotates the original message with a reason and sends it out the
// error port. The conductor never authors a reply of its own. attrs are extra
// log attributes for the line that records the outcome (see logOutcome).
func (g *Gear) emitError(msg *fluxmsg.FluxMsg, reason string, attrs ...any) {
	if msg == nil {
		return
	}
	if msg.Metadata == nil {
		msg.Metadata = make(map[string]string, 1)
	}
	msg.Metadata["error.reason"] = reason
	g.logOutcome(msg, reason, attrs...)
	if err := g.emitter.Emit(portError, msg); err != nil {
		g.logger.Error("error emission failed", "reason", reason, "error", err)
	}
}

// logOutcome writes one line for a message that leaves on the error port, so
// that the reason is in the log and not only in the error.reason metadata.
//
// A reason that points at the scenario or at the message (no_key, no_route,
// no_destination) is a Warn. A reason that grows with the volume of traffic
// (timeout, unmatched_reply) is a Debug: an outage of the destination would
// otherwise write one Warn for each request in flight. overloaded and
// invalid_origin write their own line where they are decided.
//
// The line carries the ids that find the message in a trace and the connection
// it came from. It never carries the value of the correlation key, because a
// scenario may build the key from fields that hold card data.
func (g *Gear) logOutcome(msg *fluxmsg.FluxMsg, reason string, attrs ...any) {
	level := slog.LevelDebug
	switch reason {
	case reasonNoKey, reasonNoRoute, reasonNoDestination:
		level = slog.LevelWarn
	case reasonOverloaded, reasonInvalidOrigin:
		return
	}
	ctx := context.Background()
	if !g.logger.Enabled(ctx, level) {
		return
	}
	fields := make([]any, 0, 6+len(attrs))
	fields = append(fields, "reason", reason, "flux_id", msg.FluxID.String(), "conn_id", msg.Metadata["conn.id"])
	fields = append(fields, attrs...)
	g.logger.Log(ctx, level, "message sent to the error port", fields...)
}

// Drain refuses new requests but keeps matching replies until open tickets
// clear or ctx expires.
func (g *Gear) Drain(ctx context.Context) error {
	if g.engine == nil {
		return nil
	}
	if err := g.engine.Drain(ctx); err != nil {
		return fmt.Errorf("conductor: %w", err)
	}
	return nil
}

// Stop releases the correlation engine. Idempotent.
func (g *Gear) Stop() error {
	if g.engine != nil {
		g.engine.Close()
	}
	return nil
}

// cloneMsg returns an independent copy of msg: Data and Metadata are
// deep-cloned and the Path slice is copied, so mutating the copy (strip, origin
// stamp, hop append) never touches the original. RawPayload is shared: it is
// treated as read-only on these paths. Used to keep the parked request and the
// retained outcome pristine and free of aliasing with the in-flight message.
func cloneMsg(msg *fluxmsg.FluxMsg) *fluxmsg.FluxMsg {
	if msg == nil {
		return nil
	}
	cp := *msg
	cp.Data = deepCloneMap(msg.Data)
	cp.Metadata = cloneMeta(msg.Metadata)
	if msg.Path != nil {
		cp.Path = append([]*fluxmsg.Hop(nil), msg.Path...)
	}
	return &cp
}

// deepCloneMap recursively clones a data map so nested field trees are not
// shared between the parked original and the outbound copy. It clones both
// map[string]any and map[any]any nested maps, mirroring FluxMsg.Get/Set (a
// CBOR/YAML round trip can yield either), so a parked field under a
// map[any]any parent is not silently shared.
func deepCloneMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = cloneValue(v)
	}
	return out
}

func cloneValue(v any) any {
	switch nested := v.(type) {
	case map[string]any:
		return deepCloneMap(nested)
	case map[any]any:
		cp := make(map[any]any, len(nested))
		for k, val := range nested {
			cp[k] = cloneValue(val)
		}
		return cp
	case []any:
		// A slice would otherwise be shared between the parked clone and the
		// mutated outbound copy; clone it (and its elements) so the two never
		// alias. ISO8583 fields are scalar, but generic FluxMsg data can nest
		// arrays.
		cp := make([]any, len(nested))
		for i, val := range nested {
			cp[i] = cloneValue(val)
		}
		return cp
	default:
		return v
	}
}

func cloneMeta(m map[string]string) map[string]string {
	if len(m) == 0 {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// returnContext captures only the return-routing metadata a reply needs to be
// sent home: the origin connection id, peer, mesh origin stamp, and tracing.
// It deliberately excludes the protocol codec fields (iso8583.*, codec.*),
// which the matched reply supplies itself. Merging the return context over a
// reply must never clobber the reply's own MTI or fields with the request's.
func returnContext(m map[string]string) map[string]string {
	if len(m) == 0 {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		if strings.HasPrefix(k, "iso8583.") || strings.HasPrefix(k, "codec.") {
			continue
		}
		out[k] = v
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// asInt reads a scenario config number, which the YAML loader may hand over as
// an int or a float64. A non-integral float or any other type reports false,
// so a typo in max_in_flight fails at Init instead of silently disabling the
// bound.
func asInt(v any) (int, bool) {
	switch n := v.(type) {
	case int:
		return n, true
	case int64:
		return int(n), true
	case float64:
		if n != float64(int(n)) {
			return 0, false
		}
		return int(n), true
	default:
		return 0, false
	}
}
