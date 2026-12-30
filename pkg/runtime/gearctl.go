// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/jaab-tech/fluxrig/pkg/bus"
	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/gearctl"
	"github.com/jaab-tech/fluxrig/pkg/registry"
	"github.com/jaab-tech/fluxrig/pkg/sdk"
)

var (
	// errGearGone ends a delivery to a gear of a scenario that was replaced.
	errGearGone = errors.New("the gear is no longer in the running scenario")
	// errGearPaused refuses an injection into a paused gear.
	errGearPaused = errors.New("the gear is paused")
)

// Metadata an injected message carries, so a reader of its records can tell it
// from traffic.
const (
	MetaInjected   = "flux.injected"
	MetaInjectedBy = "flux.injected_by"
)

// gearSlot holds one gear of the running scenario. A delivery resolves the
// gear through it, so a restart can put another instance in its place, and
// waits in it while the gear is paused.
type gearSlot struct {
	name string
	typ  string
	gctx *GearContextImpl

	// mu is held for reading by every delivery while the gear processes it, and
	// for writing to pause the gear: a pause waits for what is in flight.
	mu      sync.RWMutex
	gear    sdk.NativeGear // nil while paused
	paused  bool
	closed  bool
	resumed chan struct{} // closed when the gear runs again, or is gone

	// Under the Manager's lock.
	wires    []*wireSub // the bus wires into the gear
	inputs   map[string]bool
	since    time.Time
	by       string
	reason   string
	restarts int
	lastErr  string
}

func newGearSlot(name, typ string, gctx *GearContextImpl, g sdk.NativeGear) *gearSlot {
	return &gearSlot{name: name, typ: typ, gctx: gctx, gear: g, inputs: map[string]bool{}}
}

func (s *gearSlot) addInput(port string) { s.inputs[port] = true }

// run hands the gear that runs now to f. While the gear is paused it waits for
// a resume, the end of ctx, or the end of the scenario.
func (s *gearSlot) run(ctx context.Context, f func(sdk.NativeGear) error) error {
	for {
		s.mu.RLock()
		if s.closed {
			s.mu.RUnlock()
			return errGearGone
		}
		if !s.paused {
			err := f(s.gear)
			s.mu.RUnlock()
			return err
		}
		ch := s.resumed
		s.mu.RUnlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// runNow is run for a caller that must not wait: an injection into a paused
// gear is refused.
func (s *gearSlot) runNow(f func(sdk.NativeGear) error) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return errGearGone
	}
	if s.paused {
		return errGearPaused
	}
	return f(s.gear)
}

// hold marks the gear paused once nothing is in flight, and returns the
// instance that ran.
func (s *gearSlot) hold() sdk.NativeGear {
	s.mu.Lock()
	defer s.mu.Unlock()
	g := s.gear
	s.gear, s.paused = nil, true
	s.resumed = make(chan struct{})
	return g
}

// release puts g in the slot and lets the waiting deliveries through.
func (s *gearSlot) release(g sdk.NativeGear) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gear, s.paused = g, false
	if s.resumed != nil {
		close(s.resumed)
		s.resumed = nil
	}
}

func (s *gearSlot) isPaused() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.paused
}

// closeIfPaused ends the deliveries that wait for a paused gear.
func (s *gearSlot) closeIfPaused() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.paused {
		s.closeLocked()
	}
}

func (s *gearSlot) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeLocked()
}

func (s *gearSlot) closeLocked() {
	s.closed = true
	if s.resumed != nil {
		close(s.resumed)
		s.resumed = nil
	}
}

// wireSub is the subscription of a bus wire, which a pause lets go of and a
// resume binds again under the same durable consumer, so the stream keeps what
// arrives in between.
type wireSub struct {
	mu       sync.Mutex
	subject  string
	consumer string
	since    time.Time
	handler  bus.Handler
	sub      bus.Subscription // nil while the gear is paused
}

func (w *wireSub) Unsubscribe() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.sub == nil {
		return nil
	}
	err := w.sub.Unsubscribe()
	w.sub = nil
	return err
}

func (w *wireSub) resume(b bus.Bus) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.sub != nil {
		return nil
	}
	sub, err := bus.SubscribeWire(b, w.subject, w.consumer, w.since, w.handler)
	if err != nil {
		return fmt.Errorf("bind wire %s again: %w", w.subject, err)
	}
	w.sub = sub
	return nil
}

// sourceEmit is the emit callback of a gear's Start: sugar for emitting on its
// "out" port. Every emit path goes through publishPort.
func (m *Manager) sourceEmit(name string) func(*fluxmsg.FluxMsg) {
	return func(msg *fluxmsg.FluxMsg) {
		_ = m.publishPort(context.Background(), name, "out", msg)
	}
}

// PauseGear stops one gear of the running scenario and holds what its wires
// bring until it resumes. A gear already paused is left as it is.
func (m *Manager) PauseGear(name, by, reason string) (gearctl.Gear, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	slot, ok := m.slots[name]
	if !ok {
		return gearctl.Gear{}, errUnknownGear(name)
	}
	if !slot.isPaused() {
		m.pauseLocked(slot)
		slot.since, slot.by, slot.reason, slot.lastErr = time.Now().UTC(), by, reason, ""
		m.logger().Info("gear paused", "gear", name, "by", by, "reason", reason)
	}
	return m.gearStateLocked(slot), nil
}

// pauseLocked lets go of the bus wires, waits for the deliveries in flight,
// and stops the gear.
func (m *Manager) pauseLocked(slot *gearSlot) {
	for _, w := range slot.wires {
		if err := w.Unsubscribe(); err != nil {
			m.logger().Warn("gear pause: a wire did not let go", "gear", slot.name, "subject", w.subject, "error", err)
		}
	}
	if g := slot.hold(); g != nil {
		_ = g.Stop()
	}
	m.control.Release(slot.name)
	delete(m.activeGears, slot.name)
}

// ResumeGear starts a new instance of a paused gear with the configuration of
// the scenario, and lets through what waited for it.
func (m *Manager) ResumeGear(name, by string) (gearctl.Gear, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	slot, ok := m.slots[name]
	if !ok {
		return gearctl.Gear{}, errUnknownGear(name)
	}
	if !slot.isPaused() {
		return m.gearStateLocked(slot), nil
	}
	if err := m.resumeLocked(slot); err != nil {
		return m.gearStateLocked(slot), err
	}
	slot.since, slot.by, slot.reason = time.Now().UTC(), by, ""
	m.logger().Info("gear resumed", "gear", name, "by", by)
	return m.gearStateLocked(slot), nil
}

// RestartGear stops the gear and starts a new instance in its place. What
// arrives in between waits, as for a pause.
func (m *Manager) RestartGear(name, by, reason string) (gearctl.Gear, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	slot, ok := m.slots[name]
	if !ok {
		return gearctl.Gear{}, errUnknownGear(name)
	}
	if !slot.isPaused() {
		m.pauseLocked(slot)
	}
	if err := m.resumeLocked(slot); err != nil {
		slot.since, slot.by, slot.reason = time.Now().UTC(), by, reason
		return m.gearStateLocked(slot), err
	}
	slot.since, slot.by, slot.reason = time.Now().UTC(), by, reason
	m.logger().Info("gear restarted", "gear", name, "by", by, "reason", reason)
	return m.gearStateLocked(slot), nil
}

// errStartFailed wraps why a resume left the gear paused.
type errStartFailed struct{ err error }

func (e errStartFailed) Error() string { return e.err.Error() }
func (e errStartFailed) Unwrap() error { return e.err }

func (m *Manager) resumeLocked(slot *gearSlot) error {
	fail := func(err error) error {
		slot.lastErr = err.Error()
		m.logger().Error("gear did not start again; it stays paused", "gear", slot.name, "error", err)
		return errStartFailed{err}
	}
	g, err := m.factory.Create(slot.typ)
	if err != nil {
		return fail(fmt.Errorf("create gear %s: %w", slot.name, err))
	}
	slot.gctx.ctrl = m.control
	if err = g.Init(slot.gctx); err != nil {
		m.control.Release(slot.name)
		return fail(fmt.Errorf("init gear %s: %w", slot.name, err))
	}
	ctx := m.runCtx
	if ctx == nil {
		ctx = context.Background()
	}
	if err = g.Start(ctx, m.sourceEmit(slot.name)); err != nil {
		_ = g.Stop()
		m.control.Release(slot.name)
		return fail(fmt.Errorf("start gear %s: %w", slot.name, err))
	}
	m.activeGears[slot.name] = g
	slot.release(g)
	slot.restarts++
	slot.lastErr = ""
	for _, w := range slot.wires {
		if errW := w.resume(m.bus); errW != nil {
			slot.lastErr = errW.Error()
			m.logger().Error("gear resumed, but a wire into it is not bound", "gear", slot.name, "subject", w.subject, "error", errW)
		}
	}
	// An open tap copies through the gear, and the gear is a new instance.
	m.taps.Load().Rebind(m.tappableLocked)
	return nil
}

// GearStates lists the gears of the running scenario on this Rack.
func (m *Manager) GearStates() []gearctl.Gear {
	m.mu.Lock()
	defer m.mu.Unlock()
	names := slices.Sorted(maps.Keys(m.slots))
	out := make([]gearctl.Gear, 0, len(names))
	for _, n := range names {
		out = append(out, m.gearStateLocked(m.slots[n]))
	}
	return out
}

func (m *Manager) gearStateLocked(slot *gearSlot) gearctl.Gear {
	g := gearctl.Gear{Gear: slot.name, Type: slot.typ, State: gearctl.StateRunning,
		By: slot.by, Reason: slot.reason, Restarts: slot.restarts, Error: slot.lastErr}
	if slot.isPaused() {
		g.State = gearctl.StatePaused
	}
	if !slot.since.IsZero() {
		at := slot.since
		g.Since = &at
	}
	g.Inputs = m.injectPortsLocked(slot)
	return g
}

// injectPortsLocked are the ports a message can be injected into: those a
// wire of this Rack delivers to, and "in" of a gear that is not multi-port.
func (m *Manager) injectPortsLocked(slot *gearSlot) []string {
	ports := maps.Clone(slot.inputs)
	if g, ok := m.activeGears[slot.name]; ok {
		if _, ported := g.(sdk.PortedGear); !ported {
			ports["in"] = true
		}
	}
	return slices.Sorted(maps.Keys(ports))
}

// InjectMessage hands one message to an input port of a gear, by the path a
// wire delivers on: the hop, the tap and the metrics of the port. It answers
// once the gear has processed it, with the gear's error if there is one. The
// message carries flux.injected, and flux.injected_by when by is set.
func (m *Manager) InjectMessage(ctx context.Context, gear, port, by string, payload []byte, data map[string]any, meta map[string]string) (string, error) {
	m.mu.Lock()
	slot, ok := m.slots[gear]
	if !ok {
		m.mu.Unlock()
		return "", errUnknownGear(gear)
	}
	if port == "" {
		port = "in"
	}
	if slot.isPaused() {
		m.mu.Unlock()
		return "", errGearPaused
	}
	if !slices.Contains(m.injectPortsLocked(slot), port) {
		m.mu.Unlock()
		return "", errUnknownPort{gear: gear, port: port}
	}
	_, isPorted := m.activeGears[gear].(sdk.PortedGear)
	portID := m.portID(gear, port)
	m.mu.Unlock()

	id, err := m.idGen.NextFluxID()
	if err != nil {
		return "", fmt.Errorf("inject: a message id: %w", err)
	}
	md := make(map[string]string, len(meta)+2)
	maps.Copy(md, meta)
	md[MetaInjected] = "true"
	if by != "" {
		md[MetaInjectedBy] = by
	}
	msg := &fluxmsg.FluxMsg{FluxID: id, Metadata: md, Data: data, RawPayload: payload, TSInit: time.Now().UnixNano()}
	if msg.Data == nil {
		msg.Data = map[string]any{}
	}
	portAttrs := metric.WithAttributes(
		attribute.String("gear", gear),
		attribute.String("port", port),
		attribute.String("flux.id", portID.String()),
		attribute.String("flux.name", registry.PortEntityName(gear, port)),
	)
	process := m.processor(gear, port, portID, isPorted, portAttrs, nil, "inject")
	m.logger().Info("message injected", "gear", gear, "port", port, "flux_id", id.String(), "by", by, "size", len(payload))
	err = slot.runNow(func(g sdk.NativeGear) error { return process(ctx, msg, g) })
	return id.String(), err
}

type errUnknownPort struct{ gear, port string }

func (e errUnknownPort) Error() string {
	return fmt.Sprintf("gear %q takes no message on port %q", e.gear, e.port)
}

type errUnknownGearT struct{ gear string }

func (e errUnknownGearT) Error() string {
	return fmt.Sprintf("no gear %q runs on this Rack", e.gear)
}

func errUnknownGear(name string) error { return errUnknownGearT{gear: name} }

// bindGearCtl answers gear requests on the connection the bus has now. It is
// called again when the bus is replaced.
func (m *Manager) bindGearCtl() {
	m.ctlMu.Lock()
	defer m.ctlMu.Unlock()
	m.unbindGearCtlLocked()
	conn, ok := m.bus.Core().(*nats.Conn)
	if !ok || conn == nil {
		return
	}
	subject := gearctl.CtrlSubject(m.rackName)
	sub, err := conn.Subscribe(subject, func(msg *nats.Msg) {
		// A pause waits for the deliveries in flight and an injection for its
		// gear: neither holds up the next request.
		go m.handleGearRequest(msg)
	})
	if err != nil {
		m.logger().Error("gearctl: cannot answer gear requests", "flux.subject", subject, "error", err)
		return
	}
	m.ctlSub = sub
}

func (m *Manager) unbindGearCtl() {
	m.ctlMu.Lock()
	defer m.ctlMu.Unlock()
	m.unbindGearCtlLocked()
}

func (m *Manager) unbindGearCtlLocked() {
	if m.ctlSub != nil {
		_ = m.ctlSub.Unsubscribe()
		m.ctlSub = nil
	}
}

func (m *Manager) handleGearRequest(msg *nats.Msg) {
	var req gearctl.Request
	rep := gearctl.Reply{OK: true}
	if err := json.Unmarshal(msg.Data, &req); err != nil {
		rep = gearctl.Reply{Code: gearctl.CodeBadRequest, Error: "the request is not valid JSON"}
	} else {
		rep = m.gearRequest(req)
	}
	if req.Op != gearctl.OpList {
		m.logger().Info("gear request", "op", string(req.Op), "gear", req.Gear, "port", req.Port, "by", req.By, "ok", rep.OK, "code", rep.Code)
	}
	data, err := json.Marshal(rep)
	if err != nil || msg.Reply == "" {
		return
	}
	_ = msg.Respond(data)
}

func (m *Manager) gearRequest(req gearctl.Request) gearctl.Reply {
	var (
		g   gearctl.Gear
		err error
	)
	switch req.Op {
	case gearctl.OpList:
		return gearctl.Reply{OK: true, Gears: m.GearStates()}
	case gearctl.OpPause:
		g, err = m.PauseGear(req.Gear, req.By, req.Reason)
	case gearctl.OpResume:
		g, err = m.ResumeGear(req.Gear, req.By)
	case gearctl.OpRestart:
		g, err = m.RestartGear(req.Gear, req.By, req.Reason)
	case gearctl.OpInject:
		timeout := m.timeout
		if timeout <= 0 {
			timeout = 10 * time.Second
		}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		id, errInject := m.InjectMessage(ctx, req.Gear, req.Port, req.By, req.Payload, req.Data, req.Metadata)
		if errInject != nil {
			rep := refusal(errInject)
			rep.FluxID = id
			return rep
		}
		return gearctl.Reply{OK: true, FluxID: id}
	default:
		return gearctl.Reply{Code: gearctl.CodeBadRequest, Error: fmt.Sprintf("unknown op %q", req.Op)}
	}
	if err != nil {
		rep := refusal(err)
		if g.Gear != "" {
			rep.Gears = []gearctl.Gear{g}
		}
		return rep
	}
	return gearctl.Reply{OK: true, Gears: []gearctl.Gear{g}}
}

// refusal turns an error of a gear request into the reply's code.
func refusal(err error) gearctl.Reply {
	var (
		unknownGear errUnknownGearT
		unknownPort errUnknownPort
		startFailed errStartFailed
	)
	code := gearctl.CodeProcessFailed
	switch {
	case errors.As(err, &unknownGear), errors.Is(err, errGearGone):
		code = gearctl.CodeUnknownGear
	case errors.As(err, &unknownPort):
		code = gearctl.CodeUnknownPort
	case errors.Is(err, errGearPaused):
		code = gearctl.CodePaused
	case errors.As(err, &startFailed):
		code = gearctl.CodeStartFailed
	}
	return gearctl.Reply{Code: code, Error: err.Error()}
}
