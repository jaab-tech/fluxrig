// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package shipper

import (
	"log/slog"
	"time"
)

// outageReport is how often the shipper repeats, during one outage of the
// bus, that it still cannot ship.
const outageReport = time.Minute

// outage follows one period in which the bus refuses the logs. The shipper
// tries again each second, and a line for each try would make one outage
// many lines, which reach the Mixer once the bus is back. So the shipper
// says when shipping stops, once a minute while it stays stopped, and when
// it starts again.
type outage struct {
	since    time.Time // zero while the bus takes the logs
	reported time.Time
	failures int
}

// fail records a refused try at now.
func (o *outage) fail(now time.Time, err error) {
	o.failures++
	switch {
	case o.since.IsZero():
		o.since, o.reported = now, now
		slog.Warn("cannot ship the logs to the bus; they wait on disk and go out when the bus takes them", "error", err)
	case now.Sub(o.reported) >= outageReport:
		o.reported = now
		slog.Warn("still cannot ship the logs to the bus; they wait on disk",
			"for", now.Sub(o.since).Round(time.Second).String(), "tries", o.failures, "error", err)
	}
}

// recovered records a try at now that the bus took.
func (o *outage) recovered(now time.Time) {
	if o.since.IsZero() {
		return
	}
	slog.Info("the logs go to the bus again", "after", now.Sub(o.since).Round(time.Second).String(), "tries", o.failures)
	*o = outage{}
}
