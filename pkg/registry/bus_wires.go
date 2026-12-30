// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package registry

import "fmt"

// BusWire is one wire that a Rack reads from the bus: the subject it consumes
// and the input it feeds, as the scenario writes it.
type BusWire struct {
	Subject string
	To      string
}

// BusWires returns the wires that rack reads from the bus when it runs s: those
// whose consumer runs on rack and that do not stay on its hot lane. The runtime
// subscribes one consumer for each, and the Mixer derives the same list to know
// which consumers a scenario still uses.
func (s *Scenario) BusWires(rack string) []BusWire {
	deploy := make(map[string]string, len(s.Gears))
	for _, g := range s.Gears {
		if target, ok := g.Deploy.(string); ok {
			deploy[g.Name] = target
		}
	}
	var out []BusWire
	for _, w := range s.Wires {
		fromRack, fromGear, fromPort := splitPortRef(w.From)
		toRack, toGear, _ := splitPortRef(w.To)
		if toRack != "" && toRack != rack {
			continue
		}
		if target := deploy[toGear]; target != "" && target != rack {
			continue
		}
		sourceRack := firstNonEmpty(fromRack, deploy[fromGear], rack)
		if sourceRack == rack && w.Lane != LaneGuaranteed {
			continue // the hot lane: memory, not the bus
		}
		out = append(out, BusWire{
			Subject: fmt.Sprintf("flux.msg.%s.%s.%s", sourceRack, fromGear, fromPort),
			To:      w.To,
		})
	}
	return out
}

// DeployTargets returns the Racks that the gears of s name in deploy.
func (s *Scenario) DeployTargets() []string {
	seen := map[string]bool{}
	for _, g := range s.Gears {
		if target, ok := g.Deploy.(string); ok && target != "" {
			seen[target] = true
		}
	}
	return sortedKeys(seen)
}
