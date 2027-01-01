// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package bus

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
)

func TestDoubled(t *testing.T) {
	for deliveries, want := range map[uint64]time.Duration{
		0: time.Second, 1: time.Second, 2: 2 * time.Second, 4: 8 * time.Second, 5: 10 * time.Second, 1 << 60: 10 * time.Second,
	} {
		assert.Equal(t, want, doubled(time.Second, deliveries, 10*time.Second), "delivery %d", deliveries)
	}
}

// A handler that fails for a moment must see the message again after the
// failure passed. Without the wait its deliveries are used up at once.
func TestNatsBus_RedeliveryWaitOutlastsAShortFailure(t *testing.T) {
	nb, _ := newDLQTestStream(t)
	nb.dlqEnabled = false

	works := time.Now().Add(500 * time.Millisecond)
	handled := make(chan struct{}, 1)
	sub, err := nb.Subscribe("flux.msg.outage", func(context.Context, *fluxmsg.FluxMsg) error {
		if time.Now().Before(works) {
			return RetryAfter(errors.New("the store does not answer"), 100*time.Millisecond)
		}
		handled <- struct{}{}
		return nil
	})
	require.NoError(t, err)
	defer func() { _ = sub.Unsubscribe() }()
	require.NoError(t, nb.Publish(context.Background(), "flux.msg.outage", fluxmsg.New()))

	select {
	case <-handled:
	case <-time.After(10 * time.Second):
		t.Fatal("the message was dropped during a failure of half a second")
	}
}

// A message that failed its last delivery stays until the dead letter stream
// takes it. The handler does not see it more often because of that.
func TestNatsBus_DeadLetterIsRetriedPastTheLastDelivery(t *testing.T) {
	nb, js, _ := newDLQFailingStream(t)
	nb.dlqPublishTimeout = 200 * time.Millisecond

	var attempts atomic.Int32
	sub, err := nb.SubscribeWire("flux.msg.poison", "wire-poison", time.Time{}, func(context.Context, *fluxmsg.FluxMsg) error {
		attempts.Add(1)
		return errors.New("fails every time")
	})
	require.NoError(t, err)
	defer func() { _ = sub.Unsubscribe() }()
	require.NoError(t, nb.Publish(context.Background(), "flux.msg.poison", fluxmsg.New()))
	require.Eventually(t, func() bool { return nb.DLQFailures() >= 2 }, 20*time.Second, 10*time.Millisecond,
		"a dead letter write that failed on the last delivery must be tried again")

	_, err = js.CreateStream(context.Background(), jetstream.StreamConfig{Name: "flux-dlq", Subjects: []string{"flux.dlq.>"}})
	require.NoError(t, err)
	msg := fetchOneDLQ(t, js)
	assert.Equal(t, DLQReasonRedeliveryExhausted, msg.Headers().Get(dlqHeaderReason))
	assert.EqualValues(t, maxGuaranteedRedeliveries, attempts.Load())
}

// A consumer that an earlier release created has its delivery limit on the
// server, which drops a message past it. Binding it lifts the limit.
func TestNatsBus_BindLiftsTheDeliveryLimit(t *testing.T) {
	nb, js, _ := newDLQFailingStream(t)
	_, err := js.CreateConsumer(context.Background(), "flux", jetstream.ConsumerConfig{
		Durable: "wire-old", FilterSubject: "flux.msg.old", AckPolicy: jetstream.AckExplicitPolicy, MaxDeliver: 5, Replicas: 1,
	})
	require.NoError(t, err)

	handled := make(chan struct{}, 1)
	sub, err := nb.SubscribeWire("flux.msg.old", "wire-old", time.Time{}, func(context.Context, *fluxmsg.FluxMsg) error {
		handled <- struct{}{}
		return nil
	})
	require.NoError(t, err)
	defer func() { _ = sub.Unsubscribe() }()

	cons, err := js.Consumer(context.Background(), "flux", "wire-old")
	require.NoError(t, err)
	assert.Equal(t, -1, cons.CachedInfo().Config.MaxDeliver)
	require.NoError(t, nb.Publish(context.Background(), "flux.msg.old", fluxmsg.New()))
	select {
	case <-handled:
	case <-time.After(10 * time.Second):
		t.Fatal("the updated consumer delivers nothing")
	}
}

// A gear that is slower than the ack wait allows makes the server send copies
// of what waits in the client. They must not crowd out the messages.
func TestNatsBus_SlowHandlerWithABacklogSeesEachMessageOnce(t *testing.T) {
	nb, js := newDLQTestStream(t)
	nb.ackWait = 200 * time.Millisecond

	const messages = 1000
	var seen atomic.Int32
	done := make(chan struct{})
	for range messages {
		msg := fluxmsg.New()
		msg.FluxID = uuid.New() // the stream drops a second message with the same ID
		require.NoError(t, nb.Publish(context.Background(), "flux.msg.slow", msg))
	}
	start := time.Now()
	sub, err := nb.SubscribeWire("flux.msg.slow", "wire-slow", start.Add(-time.Minute), func(context.Context, *fluxmsg.FluxMsg) error {
		time.Sleep(3 * time.Millisecond)
		if seen.Add(1) == messages {
			close(done)
		}
		return nil
	})
	require.NoError(t, err)
	defer func() { _ = sub.Unsubscribe() }()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatalf("only %d of %d messages handled", seen.Load(), messages)
	}
	t.Logf("%d messages in %s", messages, time.Since(start))
	time.Sleep(300 * time.Millisecond)
	assert.EqualValues(t, messages, seen.Load())
	stream, err := js.Stream(context.Background(), "flux-dlq")
	require.NoError(t, err)
	assert.Zero(t, stream.CachedInfo().State.Msgs, "a slow gear is no reason for a dead letter")
}
