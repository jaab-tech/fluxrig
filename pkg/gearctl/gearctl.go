// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

// Package gearctl lets an operator pause, resume and restart one gear of a
// running scenario, and hand a message to one input port of a gear.
//
// The Mixer asks the Rack that runs the gear on one subject, with request and
// reply:
//
//	flux.gearctl.<rack>   pause, resume, restart, inject or list
//
// A paused gear is stopped. The bus wires into it stop taking messages, which
// wait in the stream for it. What the wires inside the Rack bring waits in the
// lane, and a sender that finds the lane full fails after its send timeout, as
// with a gear that cannot keep up. Resume starts a new instance of the gear with
// the configuration of the scenario, and the messages that waited reach it.
// Restart is a pause and a resume in one step. What a gear keeps only in its
// memory does not survive either.
package gearctl

import (
	"strings"
	"time"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
)

const ctrlPrefix = "flux.gearctl."

// CtrlSubject is the subject on which a Rack answers gear requests.
func CtrlSubject(rack string) string { return ctrlPrefix + fluxmsg.SubjectToken(rack) }

// Op is what a request asks.
type Op string

const (
	OpPause   Op = "pause"
	OpResume  Op = "resume"
	OpRestart Op = "restart"
	OpInject  Op = "inject"
	OpList    Op = "list"
)

// ParseOp reads an action of the API.
func ParseOp(s string) (Op, bool) {
	switch op := Op(strings.ToLower(s)); op {
	case OpPause, OpResume, OpRestart:
		return op, true
	}
	return "", false
}

// Refusal codes of a reply.
const (
	CodeBadRequest    = "bad_request"
	CodeUnknownGear   = "unknown_gear"
	CodeUnknownPort   = "unknown_port"
	CodePaused        = "gear_paused"
	CodeStartFailed   = "start_failed"
	CodeProcessFailed = "process_failed"
)

// Request is one gear request. Gear names a gear of the running scenario.
type Request struct {
	Op   Op     `json:"op"`
	Gear string `json:"gear,omitempty"`
	// By and Reason are kept with a pause, for whoever lists the gears.
	By     string `json:"by,omitempty"`
	Reason string `json:"reason,omitempty"`

	// Inject: the input port, and the message.
	Port     string            `json:"port,omitempty"`
	Payload  []byte            `json:"payload,omitempty"`
	Data     map[string]any    `json:"data,omitempty"`
	Metadata map[string]string `json:"metadata,omitempty"`
}

// State is what a gear is doing.
type State string

const (
	StateRunning State = "running"
	StatePaused  State = "paused"
)

// Gear is the state of one gear of the running scenario.
type Gear struct {
	Gear  string `json:"gear"`
	Type  string `json:"type"`
	State State  `json:"state"`
	// Since, By and Reason say who paused it, when and why. Since is set for
	// a running gear that was resumed or restarted.
	Since  *time.Time `json:"since,omitempty"`
	By     string     `json:"by,omitempty"`
	Reason string     `json:"reason,omitempty"`
	// Restarts counts the starts after the first, since the scenario applied.
	Restarts int `json:"restarts,omitempty"`
	// Error is why the last resume or restart left the gear paused.
	Error string `json:"error,omitempty"`
	// Inputs are the ports a message can be injected into.
	Inputs []string `json:"inputs,omitempty"`
}

// Reply is the answer of the Rack.
type Reply struct {
	OK    bool   `json:"ok"`
	Code  string `json:"code,omitempty"`
	Error string `json:"error,omitempty"`
	// Gears is the gear the request changed, or every gear for a list.
	Gears []Gear `json:"gears,omitempty"`
	// FluxID names the message an inject made.
	FluxID string `json:"flux_id,omitempty"`
}
