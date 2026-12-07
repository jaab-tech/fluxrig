// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

// Package runstats is the report a gear sends when a run ends: what it saw,
// for how long, and how long the round trips took. It is experimental: the
// format carries a version so it can change, and it may change until it is
// marked stable.
//
// A run controller starts a run with sim.start, carrying the run id. When the
// run ends, each gear it started publishes its report on
// flux.runstats.<controller>.<rack>, where rack is the Rack the gear runs on.
// The Rack is part of the subject on purpose: a NATS that gives each Rack its
// own permissions lets a Rack publish only under its own name, so the subject
// a report arrived on says which Rack sent it, and the controller checks it
// against the Rack it expected. Nothing in the report body is trusted for
// that.
//
// The report is protocol-neutral. Counts and latencies mean the same thing
// for any protocol, and result codes are carried as the protocol states them.
package runstats

import (
	"math/bits"
	"time"
)

// RunKey names the run, both in the command that starts it and in the report.
const RunKey = "run_id"

// Version is the report format this build writes. A report with a higher
// version is refused rather than misread.
const Version = 1

// Roles a reporting gear can play in a run. A role is a free string; these are
// the ones the built-in gears use.
const (
	RoleSource    = "source"
	RoleResponder = "responder"
	RoleObserver  = "observer"
)

// The latency histogram is log-linear: each power of two of microseconds is
// split into histogramSub buckets of equal width. A value is never more than
// one bucket width below the bucket's upper bound, so the upper bound is at
// most 25% above the true value. Below 4us each microsecond has its own
// bucket, and the last bucket holds everything from about two hours up.
const (
	histogramSub     = 4
	histogramBuckets = 128
)

// Histogram is a fixed log-linear latency histogram. A quantile read from it is
// the upper bound of its bucket, at most 25% above the true value: precise
// enough to judge a latency threshold, cheap enough for a hot path.
type Histogram struct {
	Buckets [histogramBuckets]uint64 `json:"buckets"`
	Count   uint64                   `json:"count"`
}

// bucketOf maps microseconds to a bucket index.
func bucketOf(us uint64) int {
	if us < histogramSub {
		return int(us)
	}
	e := bits.Len64(us)   // 3 or more: us has at least three significant bits
	shift := e - 3        // keep the leading bit and the two below it
	m := int(us >> shift) // 4..7
	i := histogramSub + (e-3)*histogramSub + (m - histogramSub)
	if i >= histogramBuckets {
		i = histogramBuckets - 1
	}
	return i
}

// upperBound is the exclusive upper bound of bucket i.
func upperBound(i int) time.Duration {
	if i < histogramSub {
		return time.Duration(i+1) * time.Microsecond
	}
	k := i - histogramSub
	shift := k / histogramSub
	m := uint64(k%histogramSub + histogramSub)
	return time.Duration((m+1)<<shift) * time.Microsecond
}

// Observe records one latency. A negative latency counts as zero.
func (h *Histogram) Observe(d time.Duration) {
	us := uint64(0)
	if d > 0 {
		us = uint64(d / time.Microsecond)
	}
	h.Buckets[bucketOf(us)]++
	h.Count++
}

// Merge adds the observations of o to h.
func (h *Histogram) Merge(o Histogram) {
	for i := range h.Buckets {
		h.Buckets[i] += o.Buckets[i]
	}
	h.Count += o.Count
}

// Quantile returns the upper bound of the bucket where the q-th quantile falls,
// for q between 0 and 1. An empty histogram answers zero.
func (h Histogram) Quantile(q float64) time.Duration {
	if h.Count == 0 {
		return 0
	}
	target := uint64(float64(h.Count) * q)
	if target >= h.Count {
		target = h.Count - 1
	}
	var seen uint64
	for i, n := range h.Buckets {
		seen += n
		if seen > target {
			return upperBound(i)
		}
	}
	return 0
}

// Report is what one gear saw during one run. Every count starts at zero when
// the gear starts the run. A gear fills the counts that apply to its role and
// leaves the rest at zero.
type Report struct {
	V         int    `json:"v"`
	Gear      string `json:"gear"`
	Role      string `json:"role"`
	Protocol  string `json:"protocol,omitempty"`
	RunID     string `json:"run_id"`
	StartedAt int64  `json:"started_at"` // Unix nanoseconds
	StoppedAt int64  `json:"stopped_at"` // Unix nanoseconds

	Sent       uint64 `json:"sent"`       // messages the gear originated
	Received   uint64 `json:"received"`   // requests that reached the gear
	Answered   uint64 `json:"answered"`   // answers the gear produced
	Matched    uint64 `json:"matched"`    // answers paired with their request
	Unmatched  uint64 `json:"unmatched"`  // answers with no request to pair with
	Expired    uint64 `json:"expired"`    // requests whose answer never came in time
	InFlight   uint64 `json:"in_flight"`  // requests still waiting when the run stopped
	Duplicates uint64 `json:"duplicates"` // requests whose key was already waiting
	Dropped    uint64 `json:"dropped"`    // messages the gear let go without handling
	Errors     uint64 `json:"errors"`     // messages the gear failed to handle

	// Codes counts results by the code the protocol gives them, under the
	// protocol's own spelling: a response code, a status, a reason.
	Codes map[string]uint64 `json:"codes,omitempty"`
	// Latency is the time the gear measured per answered or matched message.
	// What it measures depends on the role; the role says which.
	Latency *Histogram `json:"latency,omitempty"`
}

// Window is how long the gear ran, from its start to its stop.
func (r Report) Window() time.Duration {
	if r.StartedAt == 0 || r.StoppedAt < r.StartedAt {
		return 0
	}
	return time.Duration(r.StoppedAt - r.StartedAt)
}
