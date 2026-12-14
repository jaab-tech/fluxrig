// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package bus

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
)

func subscribeWire(t *testing.T, nb *NatsBus, subject, name string, since time.Time) (Subscription, *received) {
	t.Helper()
	got := &received{vals: map[string]int{}}
	sub, err := nb.SubscribeWire(subject, name, since, func(_ context.Context, m *fluxmsg.FluxMsg) error {
		got.add(fmt.Sprint(m.Data["v"]))
		return nil
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	return sub, got
}

func TestWireConsumerName_IsStableAndSeparatesWires(t *testing.T) {
	a := WireConsumerName("rack-b", "flux.msg.rack-a.src.out", "dst.in")
	assert.Equal(t, a, WireConsumerName("rack-b", "flux.msg.rack-a.src.out", "dst.in"), "the Rack and the Mixer derive the same name")
	assert.True(t, strings.HasPrefix(a, WireConsumerPrefix+"rack-b_"))
	assert.NotEqual(t, a, WireConsumerName("rack-c", "flux.msg.rack-a.src.out", "dst.in"), "another Rack")
	assert.NotEqual(t, a, WireConsumerName("rack-b", "flux.msg.rack-a.src.out", "other.in"), "another input of the same port")
	assert.NotContains(t, WireConsumerName("rack.with dots", "s", "t"), ".", "a consumer name has no subject separator")
}

// The consumer of a wire outlives its subscription: what is published while
// no subscription reads it is delivered to the next one, and what the
// previous one settled is not.
func TestSubscribeWire_KeepsItsPlaceAcrossSubscriptions(t *testing.T) {
	nb, js := newTestStream(t)
	const subject = "flux.wire.place"
	name := WireConsumerName("rack-b", subject, "dst.in")
	ctx := context.Background()

	first, got := subscribeWire(t, nb, subject, name, time.Time{})
	require.NoError(t, nb.Publish(ctx, subject, valued("before-1")))
	waitFor(t, 10*time.Second, "the first message", func() bool { return got.has("before-1") })
	require.NoError(t, first.Unsubscribe())

	_, err := js.Consumer(ctx, "flux", name)
	require.NoError(t, err, "Unsubscribe leaves the consumer of a wire on the server")

	for _, v := range names("between", 1, 3) {
		require.NoError(t, nb.Publish(ctx, subject, valued(v)))
	}
	_, again := subscribeWire(t, nb, subject, name, time.Time{})
	waitFor(t, 10*time.Second, "the messages published while no subscription read the wire",
		func() bool { return again.has(names("between", 1, 3)...) })
	assert.False(t, again.has("before-1"), "a settled message is not delivered again")
}

// A message the previous holder received and never acknowledged (a gear in the
// middle of a reload, a Rack that died) comes to the next one at once, not
// after the ack wait: binding the consumer resets it to its ack floor.
func TestSubscribeWire_RedeliversWhatWasLeftUnacknowledgedAtOnce(t *testing.T) {
	nb, _ := newTestStream(t) // the server's ack wait: 30 seconds
	const subject = "flux.wire.unacked"
	name := WireConsumerName("rack-b", subject, "dst.in")
	ctx := context.Background()

	held := make(chan struct{}, 1)
	first, err := nb.SubscribeWire(subject, name, time.Time{}, func(ctx context.Context, _ *fluxmsg.FluxMsg) error {
		// Hold the message, as the start gate does, and never settle it.
		if _, ok := Defer(ctx); ok {
			held <- struct{}{}
		}
		return nil
	})
	require.NoError(t, err)
	require.NoError(t, nb.Publish(ctx, subject, valued("held")))
	select {
	case <-held:
	case <-time.After(10 * time.Second):
		t.Fatal("the message never reached the first subscription")
	}
	require.NoError(t, first.Unsubscribe())

	start := time.Now()
	_, got := subscribeWire(t, nb, subject, name, time.Time{})
	waitFor(t, 10*time.Second, "the unacknowledged message", func() bool { return got.has("held") })
	assert.Less(t, time.Since(start), 30*time.Second, "delivered before the ack wait would have")
}

// A wire whose consumer does not exist starts at since: what was published
// after it and before the subscription is delivered, and what came before it
// is not.
func TestSubscribeWire_ANewConsumerStartsAtSince(t *testing.T) {
	nb, _ := newTestStream(t)
	const subject = "flux.wire.since"
	ctx := context.Background()

	require.NoError(t, nb.Publish(ctx, subject, valued("old")))
	since := time.Now() // after the server stored "old": Publish returned its ack
	require.NoError(t, nb.Publish(ctx, subject, valued("after-activation")))

	_, got := subscribeWire(t, nb, subject, WireConsumerName("rack-late", subject, "dst.in"), since)
	waitFor(t, 10*time.Second, "the message published after the activation", func() bool { return got.has("after-activation") })
	assert.False(t, got.has("old"), "a message from before the activation is not delivered")
}

// A wire consumer takes the stream's maximum age as its inactivity limit when
// no limit is configured, and the configured one otherwise.
func TestSubscribeWire_InactivityLimit(t *testing.T) {
	nb, js := newTestStream(t)
	ctx := context.Background()
	_, err := js.UpdateStream(ctx, jetstream.StreamConfig{Name: "flux", Subjects: []string{"flux.>"}, MaxAge: time.Hour})
	require.NoError(t, err)

	name := WireConsumerName("rack-b", "flux.wire.idle", "dst.in")
	subscribeWire(t, nb, "flux.wire.idle", name, time.Time{})
	c, err := js.Consumer(ctx, "flux", name)
	require.NoError(t, err)
	assert.Equal(t, time.Hour, c.CachedInfo().Config.InactiveThreshold)

	nb.wireInactive = 10 * time.Minute
	name = WireConsumerName("rack-b", "flux.wire.idle", "other.in")
	subscribeWire(t, nb, "flux.wire.idle", name, time.Time{})
	c, err = js.Consumer(ctx, "flux", name)
	require.NoError(t, err)
	assert.Equal(t, 10*time.Minute, c.CachedInfo().Config.InactiveThreshold)
}

// The Mixer deletes the wire consumers the scenario no longer names. It leaves
// the ones it names, the other consumers of the stream, and any a client still
// pulls from.
func TestPruneWireConsumers(t *testing.T) {
	nb, js := newTestStream(t)
	ctx := context.Background()

	kept := WireConsumerName("rack-b", "flux.prune.kept", "dst.in")
	dropped := WireConsumerName("rack-b", "flux.prune.dropped", "dst.in")
	reading := WireConsumerName("rack-c", "flux.prune.reading", "dst.in")
	for _, w := range []struct{ name, subject string }{{kept, "flux.prune.kept"}, {dropped, "flux.prune.dropped"}} {
		sub, _ := subscribeWire(t, nb, w.subject, w.name, time.Time{})
		require.NoError(t, sub.Unsubscribe())
	}
	subscribeWire(t, nb, "flux.prune.reading", reading, time.Time{})
	_, err := js.CreateConsumer(ctx, "flux", jetstream.ConsumerConfig{Durable: "not-a-wire", FilterSubject: "flux.prune.other"})
	require.NoError(t, err)

	// A pull of a stopped subscription can stay listed until it expires.
	waitFor(t, 30*time.Second, "the stopped subscriptions to stop pulling", func() bool {
		c, errInfo := js.Consumer(ctx, "flux", dropped)
		return errInfo == nil && c.CachedInfo().NumWaiting == 0
	})
	deleted, err := nb.PruneWireConsumers(ctx, map[string]bool{kept: true})
	require.NoError(t, err)
	assert.Equal(t, []string{dropped}, deleted)

	for _, name := range []string{kept, reading, "not-a-wire"} {
		_, errStays := js.Consumer(ctx, "flux", name)
		assert.NoError(t, errStays, "%s stays", name)
	}
	_, err = js.Consumer(ctx, "flux", dropped)
	assert.ErrorIs(t, err, jetstream.ErrConsumerNotFound)
}
