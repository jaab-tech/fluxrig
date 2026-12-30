// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/bus"
	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
)

func valuedMsg(v string) *fluxmsg.FluxMsg {
	m := fluxmsg.New()
	m.FluxID = uuid.Must(uuid.NewV7()) // the stream drops an ID it has seen
	m.Data = map[string]any{"v": v}
	return m
}

func (g *sinkGear) count(v string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	n := 0
	for _, m := range g.got {
		if fmt.Sprint(m.Data["v"]) == v {
			n++
		}
	}
	return n
}

func waitUntil(t *testing.T, within time.Duration, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !ok() {
		require.True(t, time.Now().Before(deadline), "timed out after %s waiting for %s", within, what)
		time.Sleep(50 * time.Millisecond) // poll interval
	}
}

// A scenario reload keeps a bus wire's place in the stream. A message
// published while the gears of the Rack restart is delivered to the new gear,
// and a message the old gear already handled is not delivered again.
func TestReload_BusWireDeliversWhatWasPublishedDuringTheRestart(t *testing.T) {
	srv, nb := startOutboxServer(t, t.TempDir())
	defer srv.Shutdown()
	defer nb.Close()
	ctx := context.Background()

	// The sink runs on rack-b and reads a wire from rack-a over the bus.
	mgr, _, sink := newLaneManager(t, nb, "rack-b")
	defer mgr.Shutdown()
	sc := twoGears("rack-a", "rack-b", "")
	const subject = "flux.msg.rack-a.src.out"

	require.NoError(t, mgr.ApplyScenario(ctx, sc))
	require.NoError(t, nb.Publish(ctx, subject, valuedMsg("before")))
	waitUntil(t, 10*time.Second, "the message before the reload", func() bool { return sink.count("before") == 1 })

	// The first half of a reload: the gears and the wires stop. What rack-a
	// publishes now has no consumer.
	mgr.mu.Lock()
	mgr.stopAll()
	mgr.mu.Unlock()
	for i := 1; i <= 3; i++ {
		require.NoError(t, nb.Publish(ctx, subject, valuedMsg(fmt.Sprintf("during-%d", i))))
	}

	// The second half: the scenario applies again.
	require.NoError(t, mgr.ApplyScenario(ctx, sc))
	require.NoError(t, nb.Publish(ctx, subject, valuedMsg("after")))
	waitUntil(t, 10*time.Second, "the messages published during the restart, and the next one", func() bool {
		return sink.count("during-1") == 1 && sink.count("during-2") == 1 && sink.count("during-3") == 1 && sink.count("after") == 1
	})
	require.Equal(t, 1, sink.count("before"), "a message handled before the reload is not delivered again")
}

// A Rack that restarts picks its bus wires up where the previous process left
// them: what another Rack published while it was down is delivered, and what
// it handled before is not.
func TestRestart_BusWireDeliversWhatWasPublishedWhileTheRackWasDown(t *testing.T) {
	srv, nb := startOutboxServer(t, t.TempDir())
	defer srv.Shutdown()
	defer nb.Close()
	ctx := context.Background()
	sc := twoGears("rack-a", "rack-b", "")
	const subject = "flux.msg.rack-a.src.out"

	first, _, sink := newLaneManager(t, nb, "rack-b")
	require.NoError(t, first.ApplyScenario(ctx, sc))
	require.NoError(t, nb.Publish(ctx, subject, valuedMsg("before")))
	waitUntil(t, 10*time.Second, "the message before the restart", func() bool { return sink.count("before") == 1 })
	first.Shutdown()

	for i := 1; i <= 3; i++ {
		require.NoError(t, nb.Publish(ctx, subject, valuedMsg(fmt.Sprintf("down-%d", i))))
	}

	second, _, restarted := newLaneManager(t, nb, "rack-b")
	defer second.Shutdown()
	require.NoError(t, second.ApplyScenario(ctx, sc))
	waitUntil(t, 10*time.Second, "the messages published while the Rack was down", func() bool {
		return restarted.count("down-1") == 1 && restarted.count("down-2") == 1 && restarted.count("down-3") == 1
	})
	require.Zero(t, restarted.count("before"), "a message handled before the restart is not delivered again")
}

// A Rack that applies a scenario after the activation, because it connected
// late, starts a new wire at the activation: what another Rack sent before
// this one subscribed is delivered. A message from before the activation is
// not.
func TestLateRack_BusWireStartsAtTheActivation(t *testing.T) {
	srv, nb := startOutboxServer(t, t.TempDir())
	defer srv.Shutdown()
	defer nb.Close()
	ctx := context.Background()
	const subject = "flux.msg.rack-a.src.out"

	require.NoError(t, nb.Publish(ctx, subject, valuedMsg("before-activation")))
	activatedAt := time.Now() // after the server stored the message above
	require.NoError(t, nb.Publish(ctx, subject, valuedMsg("early")))

	mgr, _, sink := newLaneManager(t, nb, "rack-b")
	defer mgr.Shutdown()
	require.NoError(t, mgr.ApplyScenarioAt(ctx, twoGears("rack-a", "rack-b", ""), activatedAt))
	waitUntil(t, 10*time.Second, "the message sent before the Rack subscribed", func() bool { return sink.count("early") == 1 })
	require.Zero(t, sink.count("before-activation"))
}

// A wire the next scenario drops keeps its consumer until the Mixer deletes
// it. Once deleted, a later scenario that brings the wire back starts it at
// that activation: what was published while the wire was dropped is not
// delivered.
func TestReload_ADroppedWireStartsAtTheActivationThatBringsItBack(t *testing.T) {
	srv, nb := startOutboxServer(t, t.TempDir())
	defer srv.Shutdown()
	defer nb.Close()
	ctx := context.Background()

	mgr, _, sink := newLaneManager(t, nb, "rack-b")
	defer mgr.Shutdown()
	withWire := twoGears("rack-a", "rack-b", "")
	withoutWire := twoGears("rack-a", "rack-b", "")
	withoutWire.Wires = nil
	const subject = "flux.msg.rack-a.src.out"

	require.NoError(t, mgr.ApplyScenario(ctx, withWire))
	require.NoError(t, nb.Publish(ctx, subject, valuedMsg("first")))
	waitUntil(t, 10*time.Second, "the first message", func() bool { return sink.count("first") == 1 })

	require.NoError(t, mgr.ApplyScenario(ctx, withoutWire))
	require.NoError(t, nb.Publish(ctx, subject, valuedMsg("while-dropped")))
	// The Mixer's pass: the active scenario reads no wire. The pull of the
	// stopped subscription can stay listed until it expires.
	name := bus.WireConsumerName("rack-b", subject, "dst.in")
	waitUntil(t, 30*time.Second, "the Mixer to delete the dropped wire's consumer", func() bool {
		deleted, err := nb.PruneWireConsumers(ctx, nil)
		require.NoError(t, err)
		return len(deleted) == 1 && deleted[0] == name
	})

	require.NoError(t, mgr.ApplyScenarioAt(ctx, withWire, time.Now()))
	require.NoError(t, nb.Publish(ctx, subject, valuedMsg("back")))
	waitUntil(t, 10*time.Second, "the message after the wire came back", func() bool { return sink.count("back") == 1 })
	require.Zero(t, sink.count("while-dropped"), "a scenario without the wire did not want its messages")
}
