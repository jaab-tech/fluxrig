// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/manager"
	"github.com/jaab-tech/fluxrig/pkg/registry"
	"github.com/jaab-tech/fluxrig/pkg/tap"
	"github.com/jaab-tech/fluxrig/pkg/telemetry"
)

var errTapNoBus = errors.New("tap: the bus is not connected")

// SetTapConfig gives the Manager the bounds of its taps (rack.tap). A Manager
// without it answers no tap request and copies nothing.
func (m *Manager) SetTapConfig(cfg tap.Config) {
	taps := tap.NewRack(m.rackName, cfg, m.publishTap)
	taps.SetNames(m.hopNames)
	m.closeKeeper()
	keeper := tap.NewKeeper(m.sendKept(), m.tapRecordsLost)
	taps.KeepWith(keeper.Add)
	m.keeper.Store(keeper)
	m.taps.Store(taps)
	m.bindTaps()
}

// hopNames names a gear of this Rack and one of its ports from their ids, for
// the path of a tap record. It reads the ids the Mixer assigned.
func (m *Manager) hopNames(gearID, portID uuid.UUID) (gear, port string) {
	if gearID == uuid.Nil {
		return "", ""
	}
	m.portsMu.RLock()
	defer m.portsMu.RUnlock()
	for name, id := range m.gearIDs {
		if id == gearID {
			gear = name
			break
		}
	}
	if gear == "" || portID == uuid.Nil {
		return gear, ""
	}
	for name, id := range m.gearPorts[gear] {
		if id == portID {
			return gear, name
		}
	}
	return gear, ""
}

// sendKept returns the sender of the tap records to store. It publishes them
// to their stream and waits until the stream has them. The connection the bus
// has now is asked for each time: the bus can be replaced.
func (m *Manager) sendKept() tap.KeptSender {
	var (
		of *nats.Conn
		js jetstream.JetStream
	)
	return func(ctx context.Context, records []tap.Kept) (int, error) {
		conn, ok := m.bus.Core().(*nats.Conn)
		// A connection that is away would hold the records in its buffer too.
		if !ok || conn == nil || !conn.IsConnected() {
			return 0, errTapNoBus
		}
		if conn != of {
			var err error
			if js, err = jetstream.New(conn); err != nil {
				return 0, err
			}
			of = conn
		}
		var (
			acks    []jetstream.PubAckFuture
			errSend error
		)
		for _, r := range records {
			ack, err := js.PublishAsync(r.Subject, r.Data, jetstream.WithMsgID(r.ID.String()))
			if err != nil {
				errSend = err
				break
			}
			acks = append(acks, ack)
		}
		for i, ack := range acks {
			select {
			case <-ack.Ok():
			case err := <-ack.Err():
				return i, keptError(err)
			case <-ctx.Done():
				return i, ctx.Err()
			}
		}
		return len(acks), keptError(errSend)
	}
}

func keptError(err error) error {
	switch {
	case errors.Is(err, nats.ErrMaxPayload):
		return fmt.Errorf("%w: %w", tap.ErrRecordTooLarge, err)
	case errors.Is(err, jetstream.ErrNoStreamResponse), errors.Is(err, nats.ErrNoResponders):
		return fmt.Errorf("%w: %w", tap.ErrNoStore, err)
	}
	return err
}

func (m *Manager) tapRecordsLost(n, total int, why error) {
	if tm := telemetry.GetMetrics(); tm != nil && tm.TapRecordsLost != nil {
		tm.TapRecordsLost.Add(context.Background(), int64(n))
	}
	m.logger().Warn("Tap records were not stored. The messages they copy are not affected",
		"records", n, "since_start", total, "error", why)
}

// closeKeeper sends the tap records that wait, for a short while.
func (m *Manager) closeKeeper() {
	if k := m.keeper.Swap(nil); k != nil {
		ctx, cancel := context.WithTimeout(context.Background(), keeperCloseWait)
		defer cancel()
		k.Close(ctx)
	}
}

// keeperCloseWait bounds how long a Rack that stops still sends tap records.
const keeperCloseWait = 3 * time.Second

// publishTap sends one live record on core NATS. A record that finds no bus is
// lost: a live tap is a view, and nothing waits for it.
func (m *Manager) publishTap(subject string, data []byte) error {
	conn, ok := m.bus.Core().(*nats.Conn)
	if !ok || conn == nil {
		return errTapNoBus
	}
	return conn.Publish(subject, data)
}

// bindTaps answers tap requests on the connection the bus has now. It is called
// again when the bus is replaced.
func (m *Manager) bindTaps() {
	m.tapMu.Lock()
	defer m.tapMu.Unlock()
	m.unbindTapsLocked()
	taps := m.taps.Load()
	if taps == nil {
		return
	}
	conn, ok := m.bus.Core().(*nats.Conn)
	if !ok || conn == nil {
		return
	}
	subject := tap.CtrlSubject(m.rackName)
	sub, err := conn.Subscribe(subject, func(msg *nats.Msg) { m.handleTapRequest(taps, msg) })
	if err != nil {
		m.logger().Error("tap: cannot answer tap requests", "flux.subject", subject, "error", err)
		return
	}
	m.tapSub = sub
}

// unbindTaps stops answering tap requests. A stopped Manager must not answer:
// a Rack replaces its Manager when it enrolls, and the old one, with no gears,
// would answer unknown_gear to a request the new one can serve.
func (m *Manager) unbindTaps() {
	m.tapMu.Lock()
	defer m.tapMu.Unlock()
	m.unbindTapsLocked()
}

func (m *Manager) unbindTapsLocked() {
	if m.tapSub != nil {
		_ = m.tapSub.Unsubscribe()
		m.tapSub = nil
	}
}

func (m *Manager) handleTapRequest(taps *tap.Rack, msg *nats.Msg) {
	var req tap.Request
	var rep tap.Reply
	if err := json.Unmarshal(msg.Data, &req); err != nil {
		rep = tap.Reply{Code: tap.CodeBadRequest, Error: "the request is not valid JSON"}
	} else {
		rep = taps.Handle(req, m.lookupTappable)
	}
	if req.Op == tap.OpOpen || req.Op == tap.OpClose {
		// A viewer renews its tap about every half minute while it watches. A
		// renewal that changes nothing is logged at debug, so info carries the
		// openings, the changes, the closings and the refusals.
		log := m.logger().Info
		if rep.OK && req.Op == tap.OpOpen && len(rep.Taps) == 1 && rep.Taps[0].Renewed {
			log = m.logger().Debug
		}
		log("tap request",
			"op", string(req.Op), "gear", req.Gear, "port", req.Port, "clear", req.Clear,
			"ok", rep.OK, "code", rep.Code)
	}
	data, err := json.Marshal(rep)
	if err != nil || msg.Reply == "" {
		return
	}
	_ = msg.Respond(data)
}

// lookupTappable finds a port of the running scenario for a tap request.
func (m *Manager) lookupTappable(gear, port string) (v tap.Viewer, gearOK, portOK bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.tappableLocked(gear, port)
}

// tappableLocked finds a port of the running scenario. Called with m.mu held.
// A port is known when the scenario wires it, when it is in or out, or when
// the gear has emitted on it. v is nil for a gear that has no spec of its
// messages: the Rack then builds a record from the message itself.
func (m *Manager) tappableLocked(gear, port string) (v tap.Viewer, gearOK, portOK bool) {
	g, ok := m.activeGears[gear]
	if !ok {
		return nil, false, false
	}
	m.portsMu.RLock()
	_, portOK = m.gearPorts[gear][port]
	m.portsMu.RUnlock()
	v, _ = g.(tap.Viewer)
	return v, true, portOK
}

// applyScenarioTapsLocked opens the taps that sc declares for the gears of
// this Rack, and closes those it no longer declares. Called with m.mu held.
func (m *Manager) applyScenarioTapsLocked(sc *registry.Scenario) {
	want := map[tap.Point]tap.ScenarioTap{}
	for _, g := range sc.Gears {
		target, _ := g.Deploy.(string)
		if len(g.Taps) == 0 || (target != "" && target != m.rackName) {
			continue
		}
		for port, t := range g.Taps {
			if t == nil {
				continue
			}
			want[tap.Point{Gear: g.Name, Port: port}] = tap.ScenarioTap{Keep: t.KeepDuration(), Clear: t.Clear}
		}
	}
	for _, problem := range m.taps.Load().SetScenario(want, m.tappableLocked) {
		m.logger().Warn("tap: a tap of the scenario is not open as declared", "problem", problem)
	}
}

// observeTap copies a message that crossed a port of gear to its tap, when one
// is open.
func (m *Manager) observeTap(gear, port string, dir tap.Direction, msg *fluxmsg.FluxMsg) {
	if t := m.taps.Load(); t.Active(gear, port) {
		t.Observe(gear, port, dir, msg)
	}
}

// scenarioURN names sc as the content store does: name:version. It is empty
// for a scenario without a name or a version.
func scenarioURN(sc *registry.Scenario) string {
	if sc == nil || sc.Meta.Name == "" || sc.Meta.Version == "" {
		return ""
	}
	return fluxmsg.SubjectToken(sc.Meta.Name) + ":" + manager.SemverTag(sc.Meta.Version)
}
