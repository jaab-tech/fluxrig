// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package registry

import (
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/jaab-tech/fluxrig/pkg/idgen"
)

// Entity is one record of the registry, as a reader sees it: a node that
// enrolled (a Mixer, a Rack, a Snake or a node of another kind) or an entity
// of the active scenario (the scenario, a gear, a port or a wire). It carries
// no secret and no configuration.
type Entity struct {
	EntityID uuid.UUID `json:"entity_id"`
	// Type names the kind of entity: MIXER, RACK, SNAKE, SCENARIO, GEAR,
	// PORT_INPUT, PORT_OUTPUT or WIRE.
	Type   string `json:"type"`
	TypeID uint8  `json:"type_id"`
	// Kind is the kind a node declared when it enrolled, such as
	// robot-runner. Empty for a Rack and for the entities of a scenario.
	Kind      string    `json:"kind,omitempty"`
	MachineID uuid.UUID `json:"machine_id"`
	MixerID   uuid.UUID `json:"mixer_id"`
	Name      string    `json:"name"`
	Status    string    `json:"status"`
	Version   string    `json:"version,omitempty"`
	IP        string    `json:"ip,omitempty"`
	Port      int       `json:"port,omitempty"`
	// Online reports a heartbeat within the liveness TTL. Nodes only.
	Online    bool      `json:"online"`
	FirstSeen time.Time `json:"first_seen"`
	LastSeen  time.Time `json:"last_seen"`
	// Attributes are what the registry records beside the name: the kind of
	// a node, and for a scenario entity its gear type, ports, ends and
	// scenario.
	Attributes map[string]any `json:"attributes,omitempty"`
}

// TypeName names an entity type, or gives its number for a type with no name.
func TypeName(typeID uint8) string {
	if n := idgen.EntityType(typeID).String(); n != "" {
		return n
	}
	return "TYPE_" + strconv.Itoa(int(typeID))
}
