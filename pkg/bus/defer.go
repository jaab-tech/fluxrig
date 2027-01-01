// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package bus

import (
	"context"
	"sync"
	"time"
)

// A delivery is settled when its handler returns: acknowledged on nil,
// redelivered on an error. A handler that hands the message to work that
// finishes later, such as an asynchronous pipeline, would have it
// acknowledged before that work is done, and a stop or a crash in between
// would lose it. Defer lets such a handler settle the delivery itself.

type deferKey struct{}

type deferral struct {
	mu       sync.Mutex
	taken    bool  // Defer was called during the handler
	returned bool  // the handler has returned
	finished bool  // done has been called
	early    bool  // the handler's work finished before the handler returned
	result   error // outcome reported before the handler returned
	wait     time.Duration
	done     func(error)
}

// SetRetryWait has the delivery that ctx belongs to come again after a pause
// if it fails, as RetryAfter does for one error. It holds for the error a
// handler returns and for the one it settles a deferred delivery with. A
// context without a delivery to settle is left alone.
func SetRetryWait(ctx context.Context, wait time.Duration) {
	if d, ok := ctx.Value(deferKey{}).(*deferral); ok {
		d.mu.Lock()
		d.wait = wait
		d.mu.Unlock()
	}
}

// Defer takes over the settlement of the delivery that ctx belongs to. The
// delivery is not settled when the handler returns nil; it is settled when
// the returned function is called: acknowledged on nil, redelivered on an
// error, as a handler's return would. Call it exactly once; later calls do
// nothing. A handler that returns an error settles the delivery with that
// error, and the function then does nothing.
//
// ok is false when the delivery cannot be deferred: the context comes from
// a path without acknowledgement (a wire in memory), Defer was already
// called, or the handler has returned. The caller then completes its work
// before it returns, as without Defer.
func Defer(ctx context.Context) (settle func(error), ok bool) {
	d, found := ctx.Value(deferKey{}).(*deferral)
	if !found {
		return nil, false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.taken || d.returned {
		return nil, false
	}
	d.taken = true
	return d.complete, true
}

func (d *deferral) complete(err error) {
	d.mu.Lock()
	if d.finished || d.early {
		d.mu.Unlock()
		return
	}
	if !d.returned {
		d.early, d.result = true, err
		d.mu.Unlock()
		return
	}
	d.finished = true
	wait := d.wait
	d.mu.Unlock()
	d.done(RetryAfter(err, wait))
}

// RunDeferrable runs handle with a context in which Defer works, and calls
// done exactly once with the outcome of the delivery: at once when handle
// returns an error or does not defer, otherwise when the deferred work
// settles. It reports whether the outcome is still to come.
func RunDeferrable(ctx context.Context, handle func(context.Context) error, done func(error)) (deferred bool) {
	d := &deferral{done: done}
	err := handle(context.WithValue(ctx, deferKey{}, d))
	d.mu.Lock()
	d.returned = true
	switch {
	case err != nil || !d.taken:
		d.finished = true
	case d.early:
		d.finished = true
		err = d.result
	default:
		d.mu.Unlock()
		return true
	}
	wait := d.wait
	d.mu.Unlock()
	done(RetryAfter(err, wait))
	return false
}
