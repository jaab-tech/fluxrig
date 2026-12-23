// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package io

import (
	"context"
	"encoding/binary"
	stdio "io"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/idgen"
)

// freeAddr returns an address nothing listens on yet.
func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())
	return addr
}

func startWaitClient(t *testing.T, addr string, wait time.Duration) *Client {
	t.Helper()
	cfg := DefaultConfig()
	cfg.Mode = ModeClient
	cfg.Connect = addr
	cfg.ReconnectWait = Duration(50 * time.Millisecond)
	cfg.StartWait = Duration(wait)
	require.NoError(t, cfg.Validate())
	gen, err := idgen.New(uuid.New())
	require.NoError(t, err)
	c := NewClient(&cfg, slog.New(slog.DiscardHandler), func(*fluxmsg.FluxMsg) {}, gen)
	require.NoError(t, c.Start(context.Background()))
	t.Cleanup(func() { _ = c.Stop() })
	return c
}

func probe() *fluxmsg.FluxMsg {
	m := fluxmsg.New()
	m.RawPayload = []byte("0800-start-wait-probe")
	return m
}

// A scenario starts its gears together, so a client is asked to send before
// its upstream listens. Within start_wait the send waits for the first
// connection and goes out on it, instead of being lost.
func TestASendBeforeTheUpstreamListensWaitsForIt(t *testing.T) {
	addr := freeAddr(t)
	c := startWaitClient(t, addr, 10*time.Second)

	sent := make(chan error, 1)
	go func() {
		_, err := c.Process(context.Background(), probe())
		sent <- err
	}()

	// The upstream starts listening after the send was made.
	time.Sleep(200 * time.Millisecond)
	l, err := net.Listen("tcp", addr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })

	conn, err := l.Accept()
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(10*time.Second)))

	var size [2]byte
	_, err = stdio.ReadFull(conn, size[:])
	require.NoError(t, err)
	got := make([]byte, binary.BigEndian.Uint16(size[:]))
	_, err = stdio.ReadFull(conn, got)
	require.NoError(t, err)
	require.Equal(t, "0800-start-wait-probe", string(got))

	select {
	case err = <-sent:
		require.NoError(t, err, "the send that waited for the first connection failed")
	case <-time.After(10 * time.Second):
		t.Fatal("the send did not return after the connection came up")
	}
}

// The wait is a start window, not a retry: once it has closed, a send with no
// connection fails at once, so an upstream that never comes up does not hold
// every message behind it.
func TestASendAfterTheStartWindowFailsAtOnce(t *testing.T) {
	const window = 300 * time.Millisecond
	c := startWaitClient(t, freeAddr(t), window)

	_, err := c.Process(context.Background(), probe())
	require.Error(t, err, "a send with no upstream succeeded")

	began := time.Now()
	_, err = c.Process(context.Background(), probe())
	require.Error(t, err)
	require.Less(t, time.Since(began), window, "a send after the window waited for another one")
}

// The wait ends with the caller: a send whose context is done does not keep
// waiting for a connection.
func TestTheStartWaitEndsWithTheCaller(t *testing.T) {
	const window = 10 * time.Second
	c := startWaitClient(t, freeAddr(t), window)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	began := time.Now()
	_, err := c.Process(ctx, probe())
	require.Error(t, err)
	require.Less(t, time.Since(began), window)
}

// start_wait is off by default, and a server refuses it: a server answers on
// connections that are already open, so it has no first connection to wait for.
func TestStartWaitIsOffUnlessAskedFor(t *testing.T) {
	cfg := DefaultConfig()
	require.Zero(t, cfg.StartWait)

	cfg.Mode = ModeServer
	cfg.Bind = ":0"
	cfg.StartWait = Duration(time.Second)
	require.Error(t, cfg.Validate(), "a server accepted start_wait, which only a client reads")
}

// A scenario writes start_wait as a duration string, as it writes
// reconnect_wait.
func TestStartWaitIsReadFromAScenario(t *testing.T) {
	cfg, err := ParseConfig(map[string]any{
		"mode": "client", "connect": "rack-issuer:18583", "start_wait": "30s",
	})
	require.NoError(t, err)
	require.NoError(t, cfg.Validate())
	require.Equal(t, Duration(30*time.Second), cfg.StartWait)
}
