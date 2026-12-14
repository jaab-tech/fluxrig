// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/sdk"
)

// deliveryLog is shared by every instance of a test gear across reloads.
type deliveryLog struct {
	mu        sync.Mutex
	vals      []string
	notReady  int                    // messages handed to a gear before its Start
	unsettled map[string]func(error) // deferred and not settled, by value
}

func (l *deliveryLog) add(v string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.vals = append(l.vals, v)
}

func (l *deliveryLog) count(v string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, got := range l.vals {
		if got == v {
			n++
		}
	}
	return n
}

func (l *deliveryLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.vals...)
}

// waitingGear is a gear whose Process cannot finish before Start, as a gear
// with a full input queue: Process waits for Start or for its context.
type waitingGear struct {
	MockGear
	log     *deliveryLog
	started chan struct{}
	once    sync.Once
}

func (g *waitingGear) Start(context.Context, func(*fluxmsg.FluxMsg)) error {
	g.once.Do(func() { close(g.started) })
	return nil
}

func (g *waitingGear) Process(ctx context.Context, msg *fluxmsg.FluxMsg) (*fluxmsg.FluxMsg, error) {
	select {
	case <-g.started:
	default:
		g.log.mu.Lock()
		g.log.notReady++
		g.log.mu.Unlock()
	}
	select {
	case <-g.started:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	g.log.add(fmt.Sprint(msg.Data["v"]))
	return nil, nil
}

// deferringGear defers the acknowledgement of each message and settles it
// only when the test says so, as an asynchronous pipeline does when its
// output has written the message.
type deferringGear struct {
	MockGear
	log *deliveryLog
}

func (g *deferringGear) Process(ctx context.Context, msg *fluxmsg.FluxMsg) (*fluxmsg.FluxMsg, error) {
	settle, ok := sdk.DeferAck(ctx)
	if !ok {
		return nil, fmt.Errorf("a wire on the bus must let the gear defer its acknowledgement")
	}
	v := fmt.Sprint(msg.Data["v"])
	g.log.mu.Lock()
	g.log.vals = append(g.log.vals, v)
	g.log.unsettled[v] = settle
	g.log.mu.Unlock()
	return nil, nil
}

func (l *deliveryLog) settle(v string) {
	l.mu.Lock()
	fn := l.unsettled[v]
	delete(l.unsettled, v)
	l.mu.Unlock()
	fn(nil)
}

// A wire that resumes after a reload first gets the messages published while
// it was down, and only then its own sync probe. A gear that cannot take a
// message before it starts held the probe behind it, the Rack waited for the
// convergence timeout, and the reload failed. The messages now wait at the
// gate until the gears start, and reach them in the order they came.
func TestReload_MessagesBeforeTheGearsStartWaitForThemInOrder(t *testing.T) {
	srv, nb := startOutboxServer(t, t.TempDir())
	defer srv.Shutdown()
	defer nb.Close()
	ctx := context.Background()

	mgr, _, _ := newLaneManager(t, nb, "rack-b")
	defer mgr.Shutdown()
	log := &deliveryLog{}
	mgr.factory.Register("test_sink", func() sdk.NativeGear {
		return &waitingGear{log: log, started: make(chan struct{})}
	})
	sc := twoGears("rack-a", "rack-b", "")
	const subject = "flux.msg.rack-a.src.out"

	require.NoError(t, mgr.ApplyScenario(ctx, sc))
	require.NoError(t, nb.Publish(ctx, subject, valuedMsg("first")))
	waitUntil(t, 10*time.Second, "the first message", func() bool { return log.count("first") == 1 })

	mgr.mu.Lock()
	mgr.stopAll()
	mgr.mu.Unlock()
	var want []string
	for i := 1; i <= 20; i++ {
		v := fmt.Sprintf("during-%02d", i)
		want = append(want, v)
		require.NoError(t, nb.Publish(ctx, subject, valuedMsg(v)))
	}

	require.NoError(t, mgr.ApplyScenario(ctx, sc), "the reload converges with a backlog on the wire")
	waitUntil(t, 10*time.Second, "the backlog", func() bool { return len(log.snapshot()) == 1+len(want) })
	require.Equal(t, append([]string{"first"}, want...), log.snapshot(), "in the order of the stream")
	log.mu.Lock()
	defer log.mu.Unlock()
	require.Zero(t, log.notReady, "no message reaches a gear before it starts")
}

// A gear that deferred its acknowledgement and did not settle a message when
// the reload stopped it gets that message again. One it settled does not come
// again.
func TestReload_AMessageTheGearDidNotFinishComesAgain(t *testing.T) {
	srv, nb := startOutboxServer(t, t.TempDir())
	defer srv.Shutdown()
	defer nb.Close()
	ctx := context.Background()

	mgr, _, _ := newLaneManager(t, nb, "rack-b")
	defer mgr.Shutdown()
	log := &deliveryLog{unsettled: map[string]func(error){}}
	mgr.factory.Register("test_sink", func() sdk.NativeGear { return &deferringGear{log: log} })
	sc := twoGears("rack-a", "rack-b", "")
	const subject = "flux.msg.rack-a.src.out"

	require.NoError(t, mgr.ApplyScenario(ctx, sc))
	for _, v := range []string{"written", "in-flight"} {
		require.NoError(t, nb.Publish(ctx, subject, valuedMsg(v)))
	}
	waitUntil(t, 10*time.Second, "both messages", func() bool { return len(log.snapshot()) == 2 })
	log.settle("written")

	require.NoError(t, mgr.ApplyScenario(ctx, sc))
	waitUntil(t, 10*time.Second, "the unfinished message again", func() bool { return log.count("in-flight") == 2 })
	require.Equal(t, 1, log.count("written"))
}

// A wire that a Rack did not run before starts at the time of the
// activation, not at new messages. Another Rack can apply the activation
// first and send at once: what it sent before this Rack subscribed arrives.
func TestApplyScenarioAt_ANewWireStartsAtTheActivation(t *testing.T) {
	srv, nb := startOutboxServer(t, t.TempDir())
	defer srv.Shutdown()
	defer nb.Close()
	ctx := context.Background()

	mgr, _, sink := newLaneManager(t, nb, "rack-b")
	defer mgr.Shutdown()
	const subject = "flux.msg.rack-a.src.out"

	require.NoError(t, nb.Publish(ctx, subject, valuedMsg("before-the-activation")))
	activatedAt := time.Now()
	require.NoError(t, nb.Publish(ctx, subject, valuedMsg("sent-first-by-rack-a")))

	require.NoError(t, mgr.ApplyScenarioAt(ctx, twoGears("rack-a", "rack-b", ""), activatedAt))
	require.NoError(t, nb.Publish(ctx, subject, valuedMsg("after")))
	waitUntil(t, 10*time.Second, "what rack-a sent after the activation", func() bool {
		return sink.count("sent-first-by-rack-a") == 1 && sink.count("after") == 1
	})
	require.Zero(t, sink.count("before-the-activation"))
}
