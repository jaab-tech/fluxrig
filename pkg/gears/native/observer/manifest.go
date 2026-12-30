// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package observer

import "github.com/jaab-tech/fluxrig/pkg/sdk"

// Manifest describes the observer. It has two paths, so the binding walk cannot
// follow a single output through it and treats it as opaque.
func (g *Gear) Manifest() sdk.Manifest {
	return sdk.Manifest{
		Type:     "observer",
		Category: sdk.CategoryObservability,
		Status:   sdk.StatusExperimental,
		Summary:  "Watches requests and their replies pass, unchanged, and measures the round trip between them.",
		DocSlug:  "observer",
		Terminus: sdk.TerminusOpaque,
		Ports: []sdk.Port{
			{Name: portIn, Dir: sdk.PortIn, Role: "request", Summary: "Requests to observe."},
			{Name: portOut, Dir: sdk.PortOut, Role: "request", Summary: "The same requests, unchanged."},
			{Name: portInReply, Dir: sdk.PortIn, Role: "reply", Summary: "Replies to pair with their requests."},
			{Name: portOutReply, Dir: sdk.PortOut, Role: "reply", Summary: "The same replies, unchanged. Nothing leaves here with terminate_reply."},
		},
		ConfigSchema: configSchemaJSON,
	}
}

const configSchemaJSON = `{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "type": "object",
  "properties": {
    "correlation_key": {
      "type": "array",
      "items": { "type": "string" },
      "minItems": 1,
      "description": "Fields that pair a reply with its request, with the same semantics as the Conductor's correlation_key."
    },
    "code_field": {
      "type": "string",
      "description": "Field of the reply whose value counts as its result code, as the protocol states it. Optional."
    },
    "protocol": {
      "type": "string",
      "description": "Label for the protocol observed, carried in the run report (e.g. iso8583, http). Optional."
    },
    "ttl": {
      "type": "string",
      "default": "30s",
      "description": "How long a request waits for its reply before it counts as expired."
    },
    "max_in_flight": {
      "type": "integer",
      "minimum": 1,
      "default": 100000,
      "description": "Requests tracked at once. Past it, a request still passes, untracked, and is counted."
    },
    "sweep_interval": {
      "type": "string",
      "default": "1s",
      "description": "How often requests past their TTL are expired."
    },
    "terminate_reply": {
      "type": "boolean",
      "default": false,
      "description": "Observe replies but do not pass them on. For generated traffic whose replies have nowhere to go."
    }
  },
  "required": ["correlation_key"]
}`
