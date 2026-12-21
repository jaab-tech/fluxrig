// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

// signinLimit counts the sign-in attempts of POST /api/v1/session in a fixed
// window: all of them, and those of each source address. Every attempt
// counts, with a right token or a wrong one, so that a refusal past the limit
// says nothing about the token. The counts live in the memory of one Mixer.
type signinLimit struct {
	mu         sync.Mutex
	now        func() time.Time
	window     time.Duration
	max        int // over every address; 0 sets no limit
	maxPerAddr int // for one address; 0 sets no limit

	start   time.Time
	total   int
	perAddr map[string]int
	// refused counts the attempts this window refused, by the limit that
	// refused them, so the trail gets one record when refusals start and one
	// with the count when the window has passed.
	refused map[string]int
}

func newSigninLimit(window time.Duration, max, maxPerAddr int, now func() time.Time) *signinLimit {
	return &signinLimit{now: now, window: window, max: max, maxPerAddr: maxPerAddr, perAddr: map[string]int{}, refused: map[string]int{}}
}

// Limits that refused an attempt.
const (
	signinLimitGlobal  = "global"
	signinLimitAddress = "address"
)

// signinDecision is what admit decided about one attempt.
type signinDecision struct {
	// refusedBy names the limit that refused the attempt; empty admits it.
	refusedBy string
	// first is true for the first refusal of this limit in the window.
	first bool
	// retryAfter is how long until the window ends.
	retryAfter time.Duration
	// closed holds, by limit, the refusals of a window that has passed and
	// that the trail has not counted yet.
	closed map[string]int
}

// admit counts one attempt from addr and says whether it may go on.
func (l *signinLimit) admit(addr string) signinDecision {
	l.mu.Lock()
	defer l.mu.Unlock()
	var d signinDecision
	now := l.now()
	if l.start.IsZero() || now.Sub(l.start) >= l.window {
		if len(l.refused) > 0 {
			d.closed = l.refused
		}
		l.start, l.total, l.perAddr, l.refused = now, 0, map[string]int{}, map[string]int{}
	}
	d.retryAfter = l.start.Add(l.window).Sub(now)
	refuse := func(by string) signinDecision {
		l.refused[by]++
		d.refusedBy, d.first = by, l.refused[by] == 1
		return d
	}
	// The global limit is checked first, and an address gets an entry only
	// for an attempt that passed it, so the map holds at most max entries
	// when the global limit is set.
	if l.max > 0 && l.total >= l.max {
		return refuse(signinLimitGlobal)
	}
	if l.maxPerAddr > 0 && l.perAddr[addr] >= l.maxPerAddr {
		return refuse(signinLimitAddress)
	}
	l.total++
	l.perAddr[addr]++
	return d
}

// clientAddress is the source address of r for the per-address limit: the
// first address of header when the setting names one and the request carries
// it, else the address of the connection without its port. Only a proxy in
// front of every request can be trusted to set that header.
func clientAddress(r *http.Request, header string) string {
	if header != "" {
		if v := r.Header.Get(header); v != "" {
			first, _, _ := strings.Cut(v, ",")
			if first = strings.TrimSpace(first); first != "" {
				return first
			}
		}
	}
	if host, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
		return host
	}
	return r.RemoteAddr
}
