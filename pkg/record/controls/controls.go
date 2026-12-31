// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

// Package controls says what the audit trail does for the controls of the FINOS
// Common Cloud Controls that concern it, and evaluates them on a running Mixer.
//
// The catalogs are CCC.Logging and CCC.Core, both v2026.11. A check says what a
// requirement of the catalog asks. A requirement that no code meets has a check
// that always fails: the evaluation then says so, and does not leave it out.
package controls

import (
	"fmt"
	"strings"
	"time"

	"github.com/jaab-tech/fluxrig/pkg/viz/calm"
)

const (
	byFluxrig  = "fluxrig"
	byOperator = "operator"

	pages = "https://ccc.finos.org/catalogs/"

	causeNoAlert = "the Mixer raises no alert"
)

// The sinks of the trail, by where its copy goes.
const (
	SinkNone  = "none"
	SinkLocal = "local"
	SinkS3    = "s3"
	SinkNATS  = "nats"
	SinkOTLP  = "otlp"
)

// State is what an evaluation reads from the Mixer.
type State struct {
	// Sink is one of the Sink constants.
	Sink string
	// Seals is how many seals the chain has.
	Seals int
	// ChainError says why the trail does not verify, or could not be read. It
	// covers the chain and the newest seal of the sink. Empty when it verifies.
	ChainError string
	// SinkChecked reports that the newest seal of the sink was read and is in
	// the trail.
	SinkChecked bool
}

func (s State) outside() bool    { return s.Sink == SinkS3 || s.Sink == SinkNATS || s.Sink == SinkOTLP }
func (s State) objectSink() bool { return s.Sink == SinkS3 || s.Sink == SinkNATS }

type check struct {
	// requirement is the assessment requirement of the catalog, without the id
	// of its control: AR01.
	requirement string
	asks        string
	// cause is why the check failed. Empty when it passed.
	cause string
}

type control struct {
	id, name string
	does     string
	by       func(State) string
	// checks answers nil when nothing is in scope.
	checks func(State) []check
}

func always(by string) func(State) string { return func(State) string { return by } }

func fixed(cs ...check) func(State) []check { return func(State) []check { return cs } }

func pass(req, asks string) check        { return check{requirement: req, asks: asks} }
func fail(req, asks, cause string) check { return check{requirement: req, asks: asks, cause: cause} }

func when(ok bool, req, asks, cause string) check {
	if ok {
		return pass(req, asks)
	}
	return fail(req, asks, cause)
}

// catalog is the mapping, in the order of the two catalogs.
var catalog = []control{
	{
		id: "CCC.Logging.CN01", name: "Centralized and Comprehensive Log Aggregation",
		does: "Control-plane changes and the records of producers share one stream. The logs of the Racks and of the cloud provider reach the trail only through a producer that writes them.",
		by:   always(byFluxrig),
		checks: fixed(
			pass("one-stream", "Control-plane changes and the records of producers go to one stream"),
			fail("AR02", "Each Rack forwards all its logs to the trail", "a Rack sends its logs to the telemetry store, not to the trail"),
			fail("AR03", "The trail receives the audit and network logs of the cloud provider", "the Mixer does not collect them"),
		),
	},
	{
		id: "CCC.Logging.CN02", name: "Enforce Data Retention Policy for Logs",
		does: "record.max_age bounds the raw records before they are sealed. Seals have no age limit.",
		by:   always(byFluxrig),
		checks: fixed(
			pass("raw-retention", "A raw record is removed after record.max_age"),
			fail("AR02", "A query for records older than the retention period of the organisation returns nothing", "seals have no age limit"),
		),
	},
	{
		id: "CCC.Logging.CN03", name: "Enable Object Lock On Log Bucket",
		does: "The copy of the trail can go to an S3 bucket, a NATS object store or an OTLP collector. The lock on that store is configured outside the Mixer. A local copy has no write-once protection.",
		by: func(s State) string {
			if s.outside() {
				return byOperator
			}
			return byFluxrig
		},
		checks: func(s State) []check {
			return []check{fail("AR01", "A change or a deletion of the copy of the trail is denied before its lock expires", "the sink is "+s.Sink)}
		},
	},
	{
		id: "CCC.Logging.CN04", name: "Restrict Field And Log Type Access",
		does:   "The trail masks no field, and the API uses one token. A read session cannot read the trail.",
		by:     always(byFluxrig),
		checks: fixed(fail("AR01", "A restricted field is masked for a user without access to it", "no field is masked")),
	},
	{
		id: "CCC.Logging.CN05", name: "Ensure Log Bucket is Not Publicly Accessible",
		does: "The Mixer does not read the access policy of the bucket that holds the copy of the trail.",
		by: func(s State) string {
			if s.Sink == SinkS3 {
				return byOperator
			}
			return byFluxrig
		},
		checks: fixed(),
	},
	{
		id: "CCC.Logging.CN06", name: "Detect and Alert on Potential Log Exfiltration",
		does: "Queries and exports are counted, and the trail records each of them. The Mixer raises no alert.",
		by:   always(byFluxrig),
		checks: fixed(
			pass("reads-recorded", "Each query and each export of the trail is recorded"),
			fail("AR01", "An unusual number of queries by one principal raises an alert", causeNoAlert),
		),
	},
	{
		id: "CCC.Logging.CN07", name: "Detect and Alert on Log Service Tampering",
		does: "The Mixer logs a repair of the streams of the trail. It raises no alert.",
		by:   always(byFluxrig),
		checks: fixed(
			pass("repair-logged", "A repair of the streams of the trail is logged"),
			fail("AR01", "A change to the configuration of the trail raises an alert", causeNoAlert),
		),
	},
	{
		id: "CCC.Logging.CN08", name: "Restrict Log Sink Destinations to the Trust Perimeter",
		does: "The Mixer does not start with a remote S3 or OTLP sink whose host is not in record.sink_hosts.",
		by:   always(byFluxrig),
		checks: func(s State) []check {
			if s.Sink != SinkS3 && s.Sink != SinkOTLP {
				return nil
			}
			return []check{pass("AR01", "A sink outside the trust perimeter is refused")}
		},
	},
	{
		id: "CCC.Logging.CN09", name: "Alert on Log Ingestion Failure",
		does: "Failures of the sink and of the raw stream are counted, and a seal states the records that are missing. The Mixer raises no alert.",
		by:   always(byFluxrig),
		checks: fixed(
			pass("gaps-stated", "Failures are counted, and a seal states the records that are missing"),
			fail("AR01", "A record that is throttled or refused raises an alert", causeNoAlert),
			fail("AR02", "A source that is silent for longer than its heartbeat raises an alert", causeNoAlert),
		),
	},
	{
		id: "CCC.Logging.CN10", name: "Preserve Log Entry Boundaries on Ingestion",
		does: "A record is one JSON object. The write endpoint takes only one, and a raw record that is not one is left out of the seal and stated as missing.",
		by:   always(byFluxrig),
		checks: fixed(
			pass("AR01", "A record with line breaks or control characters is stored as one structured record"),
		),
	},
	{
		id: "CCC.Core.CN04", name: "Log All Access and Changes",
		does: "The trail records each control-plane change and each read of the trail, with its actor, its time and its result. It does not record every change that fails, or a read of other data.",
		by:   always(byFluxrig),
		checks: fixed(
			pass("changes-recorded", "Each control-plane change that the Mixer makes is recorded, with its actor, its time and its result"),
			fail("AR01", "Each attempt to change the configuration is recorded, a failed one too", "some changes that fail are not recorded"),
			fail("AR03", "Each attempt to read data is recorded", "only reads of the trail are recorded"),
		),
	},
	{
		id: "CCC.Core.CN09", name: "Ensure Integrity of Access Logs",
		does: "Seals are signed and chained, and the newest seal of an S3 or NATS sink is compared with the trail. The Mixer serves its own trail, and it can start with the trail off.",
		by:   always(byFluxrig),
		checks: func(s State) []check {
			cs := []check{
				when(s.ChainError == "" && s.Seals > 0, "integrity", "The chain of seals verifies", chainCause(s)),
				when(s.outside(), "external-copy", "The trail has a copy outside the Mixer", "the sink is "+s.Sink),
			}
			if s.objectSink() {
				cs = append(cs, when(s.SinkChecked, "sink-head", "The newest seal of the sink is in the trail", "the sink was not checked"))
			}
			return append(cs,
				fail("AR01", "The Mixer has no access to the trail of its own actions", "the Mixer writes, seals and serves it"),
				fail("AR02", "The trail cannot be turned off while the Mixer runs", "record.enabled can be false at the next start"),
			)
		},
	},
	{
		id: "CCC.Core.CN11", name: "Protect Encryption Keys",
		does:   "The key that signs the seals is a file that the operator mounts. The Mixer does not check its permissions or its age.",
		by:     always(byOperator),
		checks: fixed(),
	},
	{
		id: "CCC.Core.CN16", name: "Alert on Changes to Protective Configuration",
		does:   "The Mixer publishes no event when a restart turns a protective feature off.",
		by:     always(byFluxrig),
		checks: fixed(fail("AR01", "A change that weakens a protective feature publishes an event", "the Mixer publishes none")),
	},
}

func chainCause(s State) string {
	if s.ChainError != "" {
		return s.ChainError
	}
	return "nothing is sealed yet"
}

// key is the key of a control in the controls of a node: CALM takes letters,
// digits and hyphens.
func key(id string) string { return strings.ToLower(strings.ReplaceAll(id, ".", "-")) }

func page(id string) string {
	where := "core/core"
	if strings.HasPrefix(id, "CCC.Logging.") {
		where = "management/logging"
	}
	return pages + where + "/controls/v2026.11/" + id
}

// ForMixer is the mapping as the controls of the node of a Mixer whose trail is
// on. sink is one of the Sink constants.
func ForMixer(sink string) map[string]calm.Control {
	out := make(map[string]calm.Control, len(catalog))
	for _, c := range catalog {
		out[key(c.id)] = calm.Control{
			Description: fmt.Sprintf("%s (%s), for the audit trail of the Mixer.", c.name, c.id),
			Requirements: []calm.ControlDetail{{
				RequirementURL: calm.CCCControlURL,
				Config: calm.ControlConfig{
					ControlID: c.id, Name: c.name, Description: c.does, URL: page(c.id),
					Responsibility: c.by(State{Sink: sink}),
				},
			}},
		}
	}
	return out
}

// Evaluate evaluates each control that fluxrig is responsible for. A control of
// the operator gets no evaluation, because the Mixer cannot see how it is met.
// target is the address of the architecture and node the unique-id of the Mixer
// in it.
func Evaluate(s State, target, node, version string, at time.Time) []calm.Evaluation {
	out := make([]calm.Evaluation, 0, len(catalog))
	for _, c := range catalog {
		if c.by(s) == byOperator {
			continue
		}
		ev := calm.NewEvaluation(target, node, key(c.id), c.id, at)
		ev.Data.Engine = calm.EvaluationEngine{Name: "fluxrig-mixer", Version: version}
		checks := c.checks(s)
		for _, k := range checks {
			f := calm.Finding{Subject: node, Check: checkName(c.id, k.requirement), Description: k.asks, Cause: k.cause}
			if k.cause == "" {
				ev.Data.Passed = append(ev.Data.Passed, f)
			} else {
				ev.Data.Findings = append(ev.Data.Findings, f)
			}
		}
		switch {
		case len(checks) == 0:
			ev.Data.Status = calm.StatusNotApplicable
		case len(ev.Data.Findings) > 0:
			ev.Data.Status = calm.StatusNotMet
		default:
			ev.Data.Status = calm.StatusMet
		}
		out = append(out, ev)
	}
	return out
}

// checkName is the id of an assessment requirement (CCC.Core.CN04.AR01), or the
// name of a check of fluxrig (integrity).
func checkName(id, requirement string) string {
	if strings.HasPrefix(requirement, "AR") {
		return id + "." + requirement
	}
	return requirement
}
