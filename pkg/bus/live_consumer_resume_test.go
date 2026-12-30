// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package bus

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
)

// collectFrom subscribes at from and collects what arrives.
func collectFrom(t *testing.T, nb *NatsBus, subject string, from ResumePoint) *received {
	t.Helper()
	got := &received{vals: map[string]int{}}
	sub, err := nb.SubscribeFrom(subject, from, func(_ context.Context, m *fluxmsg.FluxMsg) error {
		got.add(fmt.Sprint(m.Data["v"]))
		return nil
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	return got
}

func resumePoint(t *testing.T, sub Subscription) ResumePoint {
	t.Helper()
	r, ok := sub.(Resumable)
	require.True(t, ok, "an acknowledged subscription can report where it stopped")
	from, ok := r.ResumePoint()
	require.True(t, ok)
	return from
}

// A subscription that resumes where the previous one stopped receives the
// messages published while no subscription existed, and not the ones the
// previous subscription settled. This is a scenario reload: the old wire is
// unsubscribed, the gears restart, and the new wire subscribes.
func TestSubscribeFrom_DeliversWhatWasPublishedInBetween(t *testing.T) {
	nb, _ := newTestStream(t)
	const subject = "flux.resume.gap"
	ctx := context.Background()

	old, got := subscribeCollect(t, nb, subject)
	for _, v := range names("before", 1, 3) {
		require.NoError(t, nb.Publish(ctx, subject, valued(v)))
	}
	waitFor(t, 10*time.Second, "the messages before the reload", func() bool { return got.has(names("before", 1, 3)...) })
	require.NoError(t, old.Unsubscribe())
	from := resumePoint(t, old)
	require.NotZero(t, from.Seq, "settled messages give a stream sequence")

	for _, v := range names("between", 1, 3) {
		require.NoError(t, nb.Publish(ctx, subject, valued(v)))
	}
	resumed := collectFrom(t, nb, subject, from)
	require.NoError(t, nb.Publish(ctx, subject, valued("after-1")))
	waitFor(t, 10*time.Second, "the messages published while no subscription existed, and the next one",
		func() bool { return resumed.has(append(names("between", 1, 3), "after-1")...) })
	require.False(t, resumed.has("before-1"), "a settled message is not delivered again")
}

// A message the old subscription received and was still handling when it
// stopped (a gear in the middle of a reload) is delivered to the new one.
func TestSubscribeFrom_DeliversWhatTheOldSubscriptionLeftUnsettled(t *testing.T) {
	nb, _ := newTestStream(t)
	const subject = "flux.resume.unsettled"
	ctx := context.Background()

	seen := &received{vals: map[string]int{}}
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	old, err := nb.Subscribe(subject, func(_ context.Context, m *fluxmsg.FluxMsg) error {
		v := fmt.Sprint(m.Data["v"])
		seen.add(v)
		if v == "in-flight" {
			<-release // still in the gear when the subscription stops
			return errors.New("the gear stopped")
		}
		return nil
	})
	require.NoError(t, err)
	require.NoError(t, nb.Publish(ctx, subject, valued("ok-1")))
	require.NoError(t, nb.Publish(ctx, subject, valued("in-flight")))
	waitFor(t, 10*time.Second, "both messages at the old subscription", func() bool { return seen.has("ok-1", "in-flight") })
	require.NoError(t, old.Unsubscribe())

	resumed := collectFrom(t, nb, subject, resumePoint(t, old))
	waitFor(t, 10*time.Second, "the in-flight message at the new subscription", func() bool { return resumed.has("in-flight") })
	require.False(t, resumed.has("ok-1"), "the settled message is not delivered again")
}

// A subscription that received nothing resumes from the moment it began, so
// a message published after it stopped and before the next one began still
// arrives.
func TestSubscribeFrom_ResumesByTimeWhenNothingWasDelivered(t *testing.T) {
	nb, _ := newTestStream(t)
	const subject = "flux.resume.empty"
	ctx := context.Background()

	old, _ := subscribeCollect(t, nb, subject)
	require.NoError(t, old.Unsubscribe())
	from := resumePoint(t, old)
	require.Zero(t, from.Seq)
	require.False(t, from.Since.IsZero())

	require.NoError(t, nb.Publish(ctx, subject, valued("between-1")))
	resumed := collectFrom(t, nb, subject, from)
	waitFor(t, 10*time.Second, "the message published between the two subscriptions",
		func() bool { return resumed.has("between-1") })
}

// Two reloads in a row with nothing delivered in between keep the first
// resume point: the second subscription reports the floor it started at.
func TestResumePoint_KeepsTheFloorUntilADelivery(t *testing.T) {
	l := newLiveConsumer(nil, nil, "flux", "flux-sub", jetstream.ConsumerConfig{}, 0, 0, nil)
	l.resumeFrom(ResumePoint{Seq: 42})
	from, ok := l.ResumePoint()
	require.True(t, ok)
	require.Equal(t, uint64(42), from.Seq)

	cfg, seq := l.resumeConfig()
	require.Equal(t, jetstream.DeliverByStartSequencePolicy, cfg.DeliverPolicy)
	require.Equal(t, uint64(42), seq)
}

// Before any message is settled, a replacement starts at the lowest pending
// sequence, not at sequence 1: settled+1 would replay the whole stream.
func TestResumeConfig_StartsAtTheLowestPendingBeforeAnySettle(t *testing.T) {
	l := newLiveConsumer(nil, nil, "flux", "flux-sub", jetstream.ConsumerConfig{}, 0, 0, nil)
	l.pending[9] = struct{}{}
	l.pending[7] = struct{}{}

	cfg, seq := l.resumeConfig()
	require.Equal(t, jetstream.DeliverByStartSequencePolicy, cfg.DeliverPolicy)
	require.Equal(t, uint64(7), seq)
	require.Equal(t, uint64(7), cfg.OptStartSeq)
}

// A replaying subscription starts over by design and reports no resume point.
func TestResumePoint_NoneForAReplay(t *testing.T) {
	l := newLiveConsumer(nil, nil, "flux", "flux-sub", jetstream.ConsumerConfig{}, 0, 0, nil)
	l.replay = true
	_, ok := l.ResumePoint()
	require.False(t, ok)
}
