// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package io

import (
	"syscall"
	"testing"
	"time"
)

// The period reaches the socket, as the wait before the first probe and as the
// time between probes. The names of these options are not the same on every
// system, so the test is for Linux.
func TestKeepAlive_PeriodReachesTheSocket(t *testing.T) {
	conn, _ := tcpPair(t)
	cfg := DefaultConfig()
	cfg.TCPKeepAlivePeriod = Duration(7 * time.Second)
	if err := cfg.applyKeepAlive(conn); err != nil {
		t.Fatal(err)
	}
	for name, opt := range map[string]int{"TCP_KEEPIDLE": syscall.TCP_KEEPIDLE, "TCP_KEEPINTVL": syscall.TCP_KEEPINTVL} {
		if got := sockOpt(t, conn, syscall.IPPROTO_TCP, opt); got != 7 {
			t.Errorf("%s = %d seconds, want 7", name, got)
		}
	}
}
