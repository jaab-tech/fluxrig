// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package registry

// The names the telemetry gives a port and a wire. They are built from the
// scenario alone (the gear and port names of each end), so a reader of the
// metrics finds a port or a wire without the entity IDs the Mixer assigned. A
// wire end that names its Rack (rack.gear.port) is named without it.

// PortEntityName names a port of a gear: "gear.port".
func PortEntityName(gear, port string) string {
	return gear + "." + port
}

// WireEntityName names a wire by its two ends: "from_gear.port->to_gear.port".
func WireEntityName(fromGear, fromPort, toGear, toPort string) string {
	return PortEntityName(fromGear, fromPort) + "->" + PortEntityName(toGear, toPort)
}
