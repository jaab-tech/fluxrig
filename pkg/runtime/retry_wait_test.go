// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/sdk"
)

// refusingGear fails every message, by the error it returns or, when later is
// set, by the one it settles the message with after Process returned.
type refusingGear struct {
	MockGear
	later bool
	mu    *sync.Mutex
	at    *[]time.Time
}

func (g *refusingGear) Process(ctx context.Context, _ *fluxmsg.FluxMsg) (*fluxmsg.FluxMsg, error) {
	g.mu.Lock()
	*g.at = append(*g.at, time.Now())
	g.mu.Unlock()
	fail := errors.New("the peer is away")
	if !g.later {
		return nil, fail
	}
	settle, ok := sdk.DeferAck(ctx)
	if !ok {
		return nil, errors.New("not deferrable")
	}
	go settle(fail)
	return nil, nil
}

// The retries of a wire with retry_wait are apart by that wait, doubled each
// time, for a gear that returns its error and for one that settles later.
func TestManager_RetryWaitOfAWire(t *testing.T) {
	const wait = 100 * time.Millisecond
	for name, tc := range map[string]struct {
		later bool
		wait  string
	}{
		"returned":          {false, wait.String()},
		"settled later":     {true, wait.String()},
		"without the field": {false, ""},
	} {
		t.Run(name, func(t *testing.T) {
			srv, nb := startOutboxServer(t, t.TempDir())
			defer srv.Shutdown()
			defer nb.Close()
			ctx := context.Background()
			mgr, _, _ := newLaneManager(t, nb, "rack-b")
			defer mgr.Shutdown()
			var (
				mu sync.Mutex
				at []time.Time
			)
			mgr.factory.Register("test_sink", func() sdk.NativeGear { return &refusingGear{later: tc.later, mu: &mu, at: &at} })
			sc := twoGears("rack-a", "rack-b", "")
			sc.Wires[0].RetryWait = tc.wait
			require.NoError(t, mgr.ApplyScenario(ctx, sc))
			require.NoError(t, nb.Publish(ctx, "flux.msg.rack-a.src.out", valuedMsg("x")))

			waitUntil(t, 10*time.Second, "five deliveries", func() bool { mu.Lock(); defer mu.Unlock(); return len(at) == 5 })
			mu.Lock()
			defer mu.Unlock()
			if tc.wait == "" {
				require.Less(t, at[4].Sub(at[0]), 15*wait, "without the field the retries do not wait")
				return
			}
			for i, want := 1, wait; i < 5; i, want = i+1, want*2 {
				require.GreaterOrEqual(t, at[i].Sub(at[i-1]), want-10*time.Millisecond, "before delivery %d", i+1)
			}
		})
	}
}
