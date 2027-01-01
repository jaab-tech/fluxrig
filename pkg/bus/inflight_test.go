// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package bus

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
)

// A gear that holds a message longer than all its ack waits together, as a
// batch does until its period ends, gets it once. If it then fails, it gets
// the message again: the wait did not use up the deliveries.
func TestSubscribe_AMessageHeldForLongIsNotDeliveredAgain(t *testing.T) {
	for name, synchronous := range map[string]bool{"settled later": false, "slow handler": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			nb, js := newDLQTestStream(t)
			nb.ackWait = 300 * time.Millisecond
			const hold = 2500 * time.Millisecond

			var calls atomic.Int32
			held := make(chan func(error), 10)
			sub, err := nb.SubscribeWire("flux.msg.held", "wire-held", time.Time{}, func(ctx context.Context, _ *fluxmsg.FluxMsg) error {
				first := calls.Add(1) == 1
				if synchronous {
					if first {
						time.Sleep(hold)
						return errors.New("the peer went away")
					}
					return nil
				}
				settle, ok := Defer(ctx)
				if !ok {
					return errors.New("not deferrable")
				}
				held <- settle
				return nil
			})
			require.NoError(t, err)
			defer func() { _ = sub.Unsubscribe() }()
			require.NoError(t, nb.Publish(context.Background(), "flux.msg.held", fluxmsg.New()))

			require.Eventually(t, func() bool { return calls.Load() == 1 }, 10*time.Second, time.Millisecond)
			time.Sleep(hold - 200*time.Millisecond)
			require.EqualValues(t, 1, calls.Load(), "a copy reached the gear while it worked on the message")
			cons, err := js.Consumer(context.Background(), "flux", "wire-held")
			require.NoError(t, err)
			assert.EqualValues(t, 1, cons.CachedInfo().Delivered.Consumer, "the server sent copies")
			if !synchronous {
				(<-held)(errors.New("the batch was refused"))
			}

			require.Eventually(t, func() bool { return calls.Load() == 2 }, 10*time.Second, time.Millisecond,
				"a message that failed after a long hold must come again")
			if !synchronous {
				(<-held)(nil)
			}
			require.Eventually(t, func() bool {
				info, errInfo := cons.Info(context.Background())
				return errInfo == nil && info.NumAckPending == 0
			}, 10*time.Second, 10*time.Millisecond)
			stream, err := js.Stream(context.Background(), "flux-dlq")
			require.NoError(t, err)
			assert.Zero(t, stream.CachedInfo().State.Msgs)
			live := sub.(*liveConsumer)
			live.mu.Lock()
			defer live.mu.Unlock()
			assert.Empty(t, live.working)
		})
	}
}
