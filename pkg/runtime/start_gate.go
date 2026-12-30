// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"sync"

	"github.com/jaab-tech/fluxrig/pkg/bus"
	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
)

// startGate holds the messages that the bus wires of a scenario receive
// before its gears start.
//
// A wire subscribes before the gears start, and its gears start only when
// the sync probe of each wire has come back (waitForConvergence). The bus
// delivers the messages of a wire one at a time, and a wire that resumes
// after a reload first gets the messages published while it was down: the
// probe comes after them. A handler that waited for the gear to start, or
// for room in a full gear, would hold the probe behind it until the
// convergence timeout. The gate instead takes the acknowledgement of each
// such message (bus.Defer), returns at once, and hands the messages to the
// gears, in order, once they run. A message the gate holds when the scenario
// stops is never acknowledged, so the bus delivers it again.
type startGate struct {
	mu     sync.Mutex
	open   bool // the gears run and the held messages are delivered
	closed bool // the scenario stopped: deliver nothing more
	held   []heldMsg
}

type heldMsg struct {
	ctx     context.Context
	msg     *fluxmsg.FluxMsg
	deliver func(context.Context, *fluxmsg.FluxMsg) error
	settle  func(error)
}

// hold keeps msg until the gate opens and reports true, or reports false
// when the caller is to deliver msg now: the gate is open or closed, or the
// delivery has no acknowledgement to defer (a wire in memory).
func (g *startGate) hold(ctx context.Context, msg *fluxmsg.FluxMsg, deliver func(context.Context, *fluxmsg.FluxMsg) error) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.open || g.closed {
		return false
	}
	settle, ok := bus.Defer(ctx)
	if !ok {
		return false
	}
	g.held = append(g.held, heldMsg{ctx: ctx, msg: msg, deliver: deliver, settle: settle})
	return true
}

// release delivers the held messages in the order they came, and those that
// come while it does, then opens the gate. It returns at once.
func (g *startGate) release() {
	go func() {
		for {
			g.mu.Lock()
			if g.closed {
				g.held = nil
				g.mu.Unlock()
				return
			}
			if len(g.held) == 0 {
				g.open = true
				g.mu.Unlock()
				return
			}
			batch := g.held
			g.held = nil
			g.mu.Unlock()

			for _, h := range batch {
				if g.isClosed() {
					break // the rest stays unacknowledged and comes again
				}
				bus.RunDeferrable(h.ctx, func(ctx context.Context) error {
					return h.deliver(ctx, h.msg)
				}, h.settle)
			}
		}
	}()
}

// close stops the gate: what it holds is dropped without an acknowledgement.
func (g *startGate) close() {
	g.mu.Lock()
	g.closed = true
	g.held = nil
	g.mu.Unlock()
}

func (g *startGate) isClosed() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.closed
}
