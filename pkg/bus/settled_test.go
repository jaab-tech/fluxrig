// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package bus

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/snake"
)

// Messages that wait behind a slow one are handled once, although their ack
// wait passes meanwhile and the server sends them again.
func TestSubscribe_ASlowMessageDoesNotMultiplyTheOthers(t *testing.T) {
	const messages = 20
	for _, durable := range []bool{false, true} {
		t.Run(fmt.Sprintf("durable=%v", durable), func(t *testing.T) {
			t.Parallel()
			s, err := snake.NewServer(context.Background(), snake.Config{Port: -1, ClusterName: "slow", StoreDir: t.TempDir()})
			require.NoError(t, err)
			t.Cleanup(s.Shutdown)
			nb := NewNatsBus("flux")
			require.NoError(t, nb.Connect(s.ClientURL(), ConnectOptions{
				Name: "slow", ConnectTimeout: 5 * time.Second, ReconnectWait: time.Second,
				AckWait: time.Second, InactiveThreshold: 30 * time.Second,
			}))
			t.Cleanup(nb.Close)
			nc, err := nats.Connect(s.ClientURL())
			require.NoError(t, err)
			t.Cleanup(nc.Close)
			js, err := jetstream.New(nc)
			require.NoError(t, err)
			_, err = js.CreateStream(context.Background(), jetstream.StreamConfig{Name: "flux", Subjects: []string{"flux.>"}})
			require.NoError(t, err)

			release := make(chan struct{})
			var handled atomic.Int32
			handler := func(context.Context, *fluxmsg.FluxMsg) error {
				if handled.Add(1) == 1 {
					<-release
				}
				return nil
			}
			var sub Subscription
			if durable {
				sub, err = SubscribeWire(nb, "flux.slow", "flux-wire-slow", time.Time{}, handler)
			} else {
				sub, err = nb.Subscribe("flux.slow", handler)
			}
			require.NoError(t, err)
			t.Cleanup(func() { _ = sub.Unsubscribe() })
			for i := range messages {
				require.NoError(t, nb.Publish(context.Background(), "flux.slow", valued(fmt.Sprint(i))))
			}

			live := sub.(*liveConsumer)
			info := func() *jetstream.ConsumerInfo {
				cons, errCons := js.Consumer(context.Background(), "flux", live.name)
				require.NoError(t, errCons)
				return cons.CachedInfo()
			}
			waitFor(t, 15*time.Second, "the server to send every message again", func() bool {
				return info().Delivered.Consumer >= 2*messages
			})
			close(release)
			waitFor(t, 15*time.Second, "every message settled", func() bool { return info().NumAckPending == 0 })
			// The copies come before a message sent after them.
			require.NoError(t, nb.Publish(context.Background(), "flux.slow", valued("last")))
			waitFor(t, 15*time.Second, "the last message", func() bool { return info().AckFloor.Stream == messages+1 })
			require.EqualValues(t, messages+1, handled.Load(), "handled, of %d messages", messages+1)
		})
	}
}

// A stream that is created again starts at sequence 1: its messages are new,
// not copies of the ones settled before.
func TestSettledLog_ARecreatedStreamIsNotSkipped(t *testing.T) {
	var log settledLog
	require.False(t, log.has(1, 100))
	log.add(1, 100)
	require.True(t, log.has(1, 100))
	require.False(t, log.has(1, 200), "the same sequence, stored at another time")
	require.False(t, log.has(1+recentSettled, 100), "another sequence in the same slot")
	log.add(1+recentSettled, 300)
	require.False(t, log.has(1, 100), "forgotten once its slot is taken")
}

// A subscription reads the messages of a stream that was deleted and created
// again, although it had settled higher sequences of the old one: when it is
// alive through the change, and when it resumes afterwards.
func TestSubscribe_ReadsAStreamCreatedAgain(t *testing.T) {
	for _, alive := range []bool{true, false} {
		// more: the new stream gets past the old place before the
		// subscription looks, so its last sequence does not show the change.
		for _, more := range []bool{false, true} {
			if !alive && more {
				continue // a place alone cannot tell these streams apart
			}
			t.Run(fmt.Sprintf("alive=%v,more=%v", alive, more), func(t *testing.T) {
				t.Parallel()
				before, after := 10, 5
				if more {
					after = 20
				}
				nb, js := newTestStream(t)
				ctx := context.Background()
				var handled atomic.Int32
				handler := func(context.Context, *fluxmsg.FluxMsg) error { handled.Add(1); return nil }
				publish := func(n int) {
					for i := range n {
						require.NoError(t, nb.Publish(ctx, "flux.again", valued(fmt.Sprint(i))))
					}
				}
				sub, err := nb.Subscribe("flux.again", handler)
				require.NoError(t, err)
				publish(before)
				live := sub.(*liveConsumer)
				waitFor(t, 10*time.Second, "the messages of the first stream", func() bool {
					from, ok := live.ResumePoint()
					return ok && from.Seq == uint64(before)+1
				})

				if !alive {
					require.NoError(t, sub.Unsubscribe())
				}
				require.NoError(t, js.DeleteStream(ctx, "flux"))
				_, err = js.CreateStream(ctx, jetstream.StreamConfig{Name: "flux", Subjects: []string{"flux.>"}})
				require.NoError(t, err)
				publish(after)
				if !alive {
					from, _ := live.ResumePoint()
					sub, err = nb.SubscribeFrom("flux.again", from, handler)
					require.NoError(t, err)
				}
				t.Cleanup(func() { _ = sub.Unsubscribe() })
				waitFor(t, 30*time.Second, "the messages of the second stream", func() bool {
					return int(handled.Load()) == before+after
				})
			})
		}
	}
}
