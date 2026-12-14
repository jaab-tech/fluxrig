// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package bus

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
)

// outcome records the calls to the done function of RunDeferrable.
type outcome struct {
	mu    sync.Mutex
	calls []error
}

func (o *outcome) done(err error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.calls = append(o.calls, err)
}

func (o *outcome) get() []error {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]error(nil), o.calls...)
}

func TestRunDeferrable_SettlesAtReturnWithoutDefer(t *testing.T) {
	var o outcome
	deferred := RunDeferrable(context.Background(), func(context.Context) error { return nil }, o.done)
	require.False(t, deferred)
	require.Equal(t, []error{nil}, o.get())

	var f outcome
	boom := errors.New("boom")
	deferred = RunDeferrable(context.Background(), func(context.Context) error { return boom }, f.done)
	require.False(t, deferred)
	require.Equal(t, []error{boom}, f.get())
}

func TestRunDeferrable_SettlesWhenTheDeferredWorkEnds(t *testing.T) {
	var o outcome
	var settle func(error)
	deferred := RunDeferrable(context.Background(), func(ctx context.Context) error {
		var ok bool
		settle, ok = Defer(ctx)
		require.True(t, ok)
		return nil
	}, o.done)
	require.True(t, deferred)
	require.Empty(t, o.get(), "nothing is settled while the work runs")

	boom := errors.New("output failed")
	settle(boom)
	settle(nil) // a second call does nothing
	require.Equal(t, []error{boom}, o.get())
}

func TestRunDeferrable_WorkThatEndsBeforeTheReturnSettlesOnce(t *testing.T) {
	var o outcome
	deferred := RunDeferrable(context.Background(), func(ctx context.Context) error {
		settle, ok := Defer(ctx)
		require.True(t, ok)
		settle(nil)
		return nil
	}, o.done)
	require.False(t, deferred)
	require.Equal(t, []error{nil}, o.get())
}

func TestRunDeferrable_AnErrorFromTheHandlerWins(t *testing.T) {
	var o outcome
	var settle func(error)
	boom := errors.New("boom")
	deferred := RunDeferrable(context.Background(), func(ctx context.Context) error {
		settle, _ = Defer(ctx)
		return boom
	}, o.done)
	require.False(t, deferred)
	settle(nil)
	require.Equal(t, []error{boom}, o.get())
}

func TestDefer_OnlyInsideADeferrableHandlerAndOnce(t *testing.T) {
	_, ok := Defer(context.Background())
	require.False(t, ok, "a wire in memory has no acknowledgement to defer")

	var after context.Context
	RunDeferrable(context.Background(), func(ctx context.Context) error {
		_, first := Defer(ctx)
		_, second := Defer(ctx)
		require.True(t, first)
		require.False(t, second)
		after = ctx
		return errors.New("settle now")
	}, func(error) {})
	_, ok = Defer(after)
	require.False(t, ok, "the handler has returned")
}

// A deferred message is not acknowledged when the handler returns: it counts
// as not delivered until the handler's work settles it. A subscription that
// resumes where this one stopped gets it again.
func TestSubscribe_ADeferredMessageIsRedeliveredUntilItIsSettled(t *testing.T) {
	nb, _ := newTestStream(t)
	const subject = "flux.defer.resume"
	ctx := context.Background()

	var mu sync.Mutex
	settles := map[string]func(error){}
	sub, err := nb.Subscribe(subject, func(ctx context.Context, m *fluxmsg.FluxMsg) error {
		settle, ok := Defer(ctx)
		require.True(t, ok, "a wire on the bus can defer its acknowledgement")
		mu.Lock()
		settles[fmt.Sprint(m.Data["v"])] = settle
		mu.Unlock()
		return nil
	})
	require.NoError(t, err)
	for _, v := range []string{"done", "open"} {
		require.NoError(t, nb.Publish(ctx, subject, valued(v)))
	}
	waitFor(t, 10*time.Second, "both deliveries", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(settles) == 2
	})
	mu.Lock()
	settles["done"](nil)
	mu.Unlock()

	require.NoError(t, sub.Unsubscribe())
	from := resumePoint(t, sub)
	again := collectFrom(t, nb, subject, from)
	waitFor(t, 10*time.Second, "the message whose work did not end", func() bool { return again.has("open") })
	require.False(t, again.has("done"), "a settled message comes before the open one, and is not delivered again")
}
