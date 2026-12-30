// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package runstats

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// capPub keeps the last publish.
type capPub struct {
	subject string
	data    []byte
}

func (c *capPub) Publish(subject string, data []byte) error {
	c.subject, c.data = subject, data
	return nil
}

func TestReportRoundTripsThroughItsSubject(t *testing.T) {
	h := &Histogram{}
	h.Observe(3 * time.Millisecond)
	in := Report{
		Gear: "observer-1", Role: RoleObserver, Protocol: "iso8583", RunID: "run-7",
		StartedAt: 100, StoppedAt: 900,
		Matched: 11, Unmatched: 1, Expired: 2,
		Codes:   map[string]uint64{"00": 10, "05": 1},
		Latency: h,
	}
	p := &capPub{}
	require.NoError(t, Send(p, "sim-load", "rack-a", in))
	require.Equal(t, "flux.runstats.sim-load.rack-a", p.subject)

	rack, out, err := Decode("sim-load", p.subject, p.data)
	require.NoError(t, err)
	require.Equal(t, "rack-a", rack, "the Rack comes from the subject, not the body")
	in.V = Version
	require.Equal(t, in, out)
	require.Equal(t, time.Duration(800), out.Window())
}

// A name that is not a plain subject token is sanitized the same way on both
// sides, so a Rack cannot use dots to land in another Rack's subject.
func TestReportSubjectsAreOneTokenPerName(t *testing.T) {
	require.Equal(t, "flux.runstats.sim-load.rack_a_b", ReportSubject("sim-load", "rack.a.b"))
	require.Equal(t, "flux.runstats.sim-load.>", ReportPattern("sim-load"))
}

func TestDecodeRefusesWhatItCannotReadSafely(t *testing.T) {
	p := &capPub{}
	require.NoError(t, Send(p, "sim-load", "rack-a", Report{Gear: "g", RunID: "r"}))

	_, _, err := Decode("other-controller", p.subject, p.data)
	require.Error(t, err, "a report on another controller's subject")

	_, _, err = Decode("sim-load", "flux.runstats.sim-load.rack-a.extra", p.data)
	require.Error(t, err, "a subject with more than one Rack token")

	for name, body := range map[string]string{
		"newer version": `{"v":2,"gear":"g","run_id":"r"}`,
		"no version":    `{"gear":"g","run_id":"r"}`,
		"no gear":       `{"v":1,"run_id":"r"}`,
		"no run":        `{"v":1,"gear":"g"}`,
		"not json":      `not json`,
	} {
		_, _, err := Decode("sim-load", p.subject, []byte(body))
		require.Error(t, err, name)
	}
}

func TestHistogramQuantilesAreUpperBoundsWithinAQuarter(t *testing.T) {
	var h Histogram
	for i := 0; i < 99; i++ {
		h.Observe(100 * time.Microsecond)
	}
	h.Observe(50 * time.Millisecond)

	p50 := h.Quantile(0.50)
	require.Greater(t, p50, 100*time.Microsecond)
	require.LessOrEqual(t, p50, 125*time.Microsecond)

	// The 100th observation is the 50ms one, so p99 lands in its bucket.
	p99 := h.Quantile(0.99)
	require.Greater(t, p99, 50*time.Millisecond)
	require.LessOrEqual(t, p99, 62500*time.Microsecond)

	require.Equal(t, time.Duration(0), (&Histogram{}).Quantile(0.5), "an empty histogram answers zero")
}

// Every value from 4us up lands in a bucket whose upper bound is above it and
// at most 25% above it, and buckets never go backwards as values grow.
func TestEveryBucketBoundIsWithinAQuarterOfItsValues(t *testing.T) {
	prev := 0
	for us := uint64(0); us < 1<<22; us += 1 + us/97 {
		i := bucketOf(us)
		require.GreaterOrEqual(t, i, prev, "bucket order at %dus", us)
		prev = i
		upper := uint64(upperBound(i) / time.Microsecond)
		require.Greater(t, upper, us, "upper bound of %dus", us)
		if us >= histogramSub {
			require.LessOrEqual(t, upper*4, us*5, "%dus reads as %dus", us, upper)
		}
	}
	require.Equal(t, histogramBuckets-1, bucketOf(^uint64(0)), "the largest value lands in the last bucket")
}

func TestHistogramMergeAddsObservations(t *testing.T) {
	var a, b Histogram
	a.Observe(time.Millisecond)
	b.Observe(time.Millisecond)
	b.Observe(time.Millisecond)
	a.Merge(b)
	require.Equal(t, uint64(3), a.Count)
}
