// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package runstats

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
)

// ReportRoot is the subject root of run reports.
const ReportRoot = "flux.runstats"

// ReportSubject is the subject a gear on rack publishes its report to, for the
// run controller named controller.
func ReportSubject(controller, rack string) string {
	return ReportRoot + "." + fluxmsg.SubjectToken(controller) + "." + fluxmsg.SubjectToken(rack)
}

// ReportPattern is the subject a run controller subscribes to for the reports
// of its runs.
func ReportPattern(controller string) string {
	return ReportRoot + "." + fluxmsg.SubjectToken(controller) + ".>"
}

// Publisher publishes one message on a subject. A core NATS connection is one.
type Publisher interface {
	Publish(subject string, data []byte) error
}

// Send publishes r for controller, from a gear on rack.
func Send(p Publisher, controller, rack string, r Report) error {
	if p == nil {
		return fmt.Errorf("runstats: no connection to send the report on")
	}
	r.V = Version
	body, err := json.Marshal(r)
	if err != nil {
		return fmt.Errorf("runstats: encode the report: %w", err)
	}
	return p.Publish(ReportSubject(controller, rack), body)
}

// Decode reads a report that arrived on subject for controller, and returns
// the Rack the subject names: the Rack that sent it, as far as the bus's
// permissions vouch for it. A report on another controller's subject, with no
// gear, no run, or a newer version than this build reads is refused rather
// than misread.
func Decode(controller, subject string, data []byte) (rack string, r Report, err error) {
	prefix := ReportRoot + "." + fluxmsg.SubjectToken(controller) + "."
	rack, ok := strings.CutPrefix(subject, prefix)
	if !ok || rack == "" || strings.Contains(rack, ".") {
		return "", Report{}, fmt.Errorf("runstats: %q is not a report subject of %q", subject, controller)
	}
	if err := json.Unmarshal(data, &r); err != nil {
		return "", Report{}, fmt.Errorf("runstats: decode the report: %w", err)
	}
	switch {
	case r.V < 1:
		return "", Report{}, fmt.Errorf("runstats: the report has no valid version")
	case r.V > Version:
		return "", Report{}, fmt.Errorf("runstats: report version %d is newer than this build reads (%d)", r.V, Version)
	case r.Gear == "":
		return "", Report{}, fmt.Errorf("runstats: the report names no gear")
	case r.RunID == "":
		return "", Report{}, fmt.Errorf("runstats: the report from %s names no run", r.Gear)
	}
	return rack, r, nil
}
