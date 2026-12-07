// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package record

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

// Publisher is the one method the emitter needs, so a Mixer's bus backs it and
// a test can capture records without NATS.
type Publisher interface {
	PublishRawBytes(ctx context.Context, subject string, data []byte) error
}

// Event is one audit record the Mixer writes about the control plane. The
// fields are the minimum a reader needs to answer who did what, when, to which
// object, and with which outcome, which is what the event-types capability
// asks for.
type Event struct {
	// Type separates the kinds of record: "management" for a change to the
	// control plane, "access" for a read of the trail, "data" for a record a
	// producer writes about traffic.
	Type string `json:"type"`
	// Action is the operation: "scenario.import", "rack.approve",
	// "record.query", and so on.
	Action string `json:"action"`
	// Actor is who asked: the API token name, or "system" for the Mixer.
	Actor string `json:"actor"`
	// Object is what the action changed or read: a Rack name, a scenario
	// name, "audit-trail".
	Object string `json:"object,omitempty"`
	// Outcome is "ok" or "refused", with Reason when refused. A read of the
	// trail writes two events: "requested" before it runs, then "ok" or
	// "failed" with its result.
	Outcome string    `json:"outcome"`
	Reason  string    `json:"reason,omitempty"`
	At      time.Time `json:"at"`
	// Attrs carries the filterable facts of the event.
	Attrs map[string]string `json:"attrs,omitempty"`
}

// Emitter writes the Mixer's own records to the raw stream. A nil Emitter is
// valid and writes nothing, so a Mixer with the trail off needs no branch.
type Emitter struct {
	Pub     Publisher
	Subject string
	Metrics *Metrics
}

// Emit writes one event. A failure is returned so the caller can log it; a
// control-plane action must not fail because the trail could not be written,
// so callers log and continue.
func (e *Emitter) Emit(ctx context.Context, ev Event) error {
	if e == nil || e.Pub == nil || e.Subject == "" {
		return nil
	}
	if ev.At.IsZero() {
		ev.At = time.Now().UTC()
	}
	if ev.Type == "" {
		ev.Type = "management"
	}
	if ev.Outcome == "" {
		ev.Outcome = "ok"
	}
	data, err := json.Marshal(ev)
	if err != nil {
		return fmt.Errorf("record: encode the event: %w", err)
	}
	if err := e.Pub.PublishRawBytes(ctx, e.Subject, data); err != nil {
		if e.Metrics != nil {
			e.Metrics.RawFailed()
		}
		return err
	}
	return nil
}
