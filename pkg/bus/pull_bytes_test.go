// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package bus

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
)

// A handler slower than the stream does not make the client drop messages: a
// batch of large ones would pass the 64 MiB the client holds for a
// subscription, and what it drops comes again only after the ack wait.
func TestSubscribe_LargeBacklogIsNotDropped(t *testing.T) {
	nb, js := newTestStream(t)
	const messages, size = 90, 900 << 10 // 79 MiB in all

	first := make(chan struct{})
	release := make(chan struct{})
	var handled atomic.Int32
	sub, err := nb.Subscribe("flux.large", func(context.Context, *fluxmsg.FluxMsg) error {
		if handled.Add(1) == 1 {
			close(first)
			<-release
		}
		return nil
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = sub.Unsubscribe() })

	body := make([]byte, size)
	for range messages {
		m := valued("x")
		m.Data["body"] = body
		require.NoError(t, nb.Publish(context.Background(), "flux.large", m))
	}
	<-first
	// Time for the client to receive all it asked for while the handler is busy.
	time.Sleep(2 * time.Second)
	close(release)
	waitFor(t, 20*time.Second, "every message", func() bool { return handled.Load() >= messages })

	live := sub.(*liveConsumer)
	cons, err := js.Consumer(context.Background(), live.stream, live.name)
	require.NoError(t, err)
	info, err := cons.Info(context.Background())
	require.NoError(t, err)
	require.Zero(t, info.NumRedelivered, "messages the client dropped and the server sent again")
	require.EqualValues(t, messages, handled.Load())
}
