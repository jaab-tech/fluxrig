// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package registry

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
)

// Scenario represents the static definition of the system topology.
// Reference: Topology Specification
type Scenario struct {
	Meta  ScenarioMeta `json:"meta" yaml:"meta"`
	Racks []RackTarget `json:"racks,omitempty" yaml:"racks,omitempty"`
	Gears []GearSpec   `json:"gears" yaml:"gears"`
	Wires []WireSpec   `json:"wires" yaml:"wires"`
}

type ScenarioMeta struct {
	Name    string `json:"name" yaml:"name" example:"payment-switch"`
	Version string `json:"version" yaml:"version" example:"1.0.0"`
	// MixerRegion names the region (the value of a Rack `region` label) that
	// hosts the Mixer. Only the topology views read it.
	MixerRegion string `json:"mixer_region,omitempty" yaml:"mixer_region,omitempty" example:"eu-west"`
	// Placement lists the label keys that nest Racks into containers in the
	// topology views, the outermost first. Empty means [region].
	Placement []string `json:"placement,omitempty" yaml:"placement,omitempty"`
	// Mixer places the Mixer in the topology views with the same label keys
	// as a Rack. Only the topology views read it.
	Mixer *MixerMeta `json:"mixer,omitempty" yaml:"mixer,omitempty"`
}

// MixerMeta is what a scenario says about its Mixer.
type MixerMeta struct {
	Labels map[string]string `json:"labels,omitempty" yaml:"labels,omitempty"`
}

// RackTarget defines where gears can run. Polymorphic (Name or Group).
type RackTarget struct {
	Name     string            `json:"name,omitempty" yaml:"name,omitempty"`
	Group    string            `json:"group,omitempty" yaml:"group,omitempty"`
	Match    *LabelMatch       `json:"match,omitempty" yaml:"match,omitempty"`
	Defaults map[string]any    `json:"defaults,omitempty" yaml:"defaults,omitempty"`
	Labels   map[string]string `json:"labels,omitempty" yaml:"labels,omitempty"`
	Config   map[string]any    `json:"config,omitempty" yaml:"config,omitempty"`
}

type LabelMatch struct {
	Labels map[string]string `json:"labels" yaml:"labels"`
}

// GearSpec defines a logical unit of processing.
type GearSpec struct {
	ID     uuid.UUID            `json:"id,omitempty" yaml:"id,omitempty" example:"100"` // Assigned by Registry/Mixer
	Name   string               `json:"name" yaml:"name" example:"iso8583-in"`
	Type   string               `json:"type" yaml:"type" example:"iso8583-server"`
	Deploy any                  `json:"deploy" yaml:"deploy" swaggertype:"string" example:"rack-group-1"` // string (Group/Rack) or map
	Config map[string]any       `json:"config" yaml:"config" swaggertype:"object,string"`
	Ports  map[string]uuid.UUID `json:"ports,omitempty" yaml:"ports,omitempty"` // Assigned by Mixer
	Doc    string               `json:"doc,omitempty" yaml:"doc,omitempty" example:"Primary Ingress"`
	// Labels are free metadata. The runtime ignores them and the topology
	// views show them.
	Labels map[string]string `json:"labels,omitempty" yaml:"labels,omitempty"`
	// Taps makes the Rack tap ports of the gear for as long as the scenario
	// runs, and the Mixer store their records. The key is the port name. A
	// port that is not in it is tapped only when a viewer asks.
	Taps map[string]*GearTap `json:"taps,omitempty" yaml:"taps,omitempty"`
}

// GearTap is a tap that the scenario declares on a port. The Rack opens it
// when it applies the scenario, with no time to live, and closes it when the
// port leaves the scenario. A viewer that taps the same port joins it: it
// cannot shorten the keep or close the tap.
type GearTap struct {
	// Keep is how long the Mixer stores each record. Required.
	Keep string `json:"keep" yaml:"keep" example:"24h"`
	// Clear stores the records with clear values. The Rack must allow clear
	// taps (rack.tap.allow_clear) and the Mixer must store clear values
	// (tap.store.keep_clear).
	Clear bool `json:"clear,omitempty" yaml:"clear,omitempty" example:"false"`
}

// KeepDuration is Keep as a duration. It is valid after Validate.
func (t *GearTap) KeepDuration() time.Duration {
	d, _ := time.ParseDuration(t.Keep)
	return d
}

// TapLimits are what the Mixer can store, from its tap.store settings.
type TapLimits struct {
	Enabled   bool
	MaxKeep   time.Duration
	KeepClear bool
}

// CheckTaps reports a tap of the scenario that the Mixer cannot store as the
// scenario says. A keep longer than the limit is refused, not shortened: the
// scenario would say one thing and the store do another.
func (s *Scenario) CheckTaps(l TapLimits) error {
	for _, g := range s.Gears {
		for _, port := range sortedTapPorts(g.Taps) {
			t := g.Taps[port]
			switch {
			case !l.Enabled:
				return fmt.Errorf("gear %s taps port %s, and this Mixer does not store tap records: tap.store.enabled is off", g.Name, port)
			case l.MaxKeep > 0 && t.KeepDuration() > l.MaxKeep:
				return fmt.Errorf("gear %s: taps.%s.keep %s is longer than the Mixer's tap.store.max_keep %s", g.Name, port, t.Keep, l.MaxKeep)
			case t.Clear && !l.KeepClear:
				return fmt.Errorf("gear %s: taps.%s.clear needs tap.store.keep_clear on the Mixer", g.Name, port)
			}
		}
	}
	return nil
}

// sortedTapPorts returns the ports of taps in order, so that the same
// scenario always reports the same problem first.
func sortedTapPorts(taps map[string]*GearTap) []string {
	ports := make([]string, 0, len(taps))
	for port := range taps {
		ports = append(ports, port)
	}
	sort.Strings(ports)
	return ports
}

// The lanes a wire can use. A wire that names none uses the hot lane when both of
// its ends run on one Rack, and the guaranteed lane otherwise.
const (
	// LaneHot carries the wire's messages through the Rack's memory: no bus, no disk,
	// delivered at most once, lost if the Rack process dies. Both ends of the wire
	// must run on the same Rack.
	LaneHot = "hot"
	// LaneGuaranteed carries them over the bus, which stores each message before the
	// emitting gear is told it was accepted.
	LaneGuaranteed = "guaranteed"
)

// MaxRetryWait bounds the retry_wait of a wire. Its last retry waits eight
// times as long.
const MaxRetryWait = 30 * time.Second

// WireSpec defines a connection between ports.
type WireSpec struct {
	ID   uuid.UUID `json:"id,omitempty" yaml:"id,omitempty"` // Assigned by Registry/Mixer
	From string    `json:"from" yaml:"from" example:"iso8583-in.out"`
	To   string    `json:"to" yaml:"to" example:"router.in"`
	// Lane is "hot", "guaranteed" or empty. Empty means hot inside one Rack and
	// guaranteed between Racks.
	Lane string `json:"lane,omitempty" yaml:"lane,omitempty" example:"guaranteed"`
	// RetryWait is how long the bus waits before it delivers a message again
	// whose gear failed, on a guaranteed wire. It doubles with each delivery, up
	// to the fifth and last. Empty delivers it again at once.
	RetryWait string `json:"retry_wait,omitempty" yaml:"retry_wait,omitempty" example:"1s"`
	// Labels are free metadata. The runtime ignores them and the topology
	// views show them.
	Labels map[string]string `json:"labels,omitempty" yaml:"labels,omitempty"`
}

// Validate ensures the Scenario is structurally sound.
func (s *Scenario) Validate() error {
	if s.Meta.Version == "" {
		return fmt.Errorf("scenario version is required")
	}

	// 1. Validate Racks
	rackNames := make(map[string]bool)
	groups := make(map[string]bool)

	for i, r := range s.Racks {
		if r.Name != "" {
			if !isValidName(r.Name) {
				return fmt.Errorf("invalid rack name: %s", r.Name)
			}
			if rackNames[r.Name] {
				return fmt.Errorf("duplicate rack name: %s", r.Name)
			}
			rackNames[r.Name] = true
		} else if r.Group != "" {
			if !isValidName(r.Group) {
				return fmt.Errorf("invalid group name: %s", r.Group)
			}
			if groups[r.Group] {
				return fmt.Errorf("duplicate group name: %s", r.Group)
			}
			groups[r.Group] = true
			if r.Match == nil || len(r.Match.Labels) == 0 {
				return fmt.Errorf("group %s requires match labels", r.Group)
			}
		} else if r.Defaults == nil {
			return fmt.Errorf("rack entry %d has no name, group, or defaults", i)
		}
	}

	// Determine if scenario defines explicit rack targets for deploy validation
	hasExplicitRacks := len(s.Racks) > 0

	// 2. Validate Gears
	gearNames := make(map[string]bool)
	deployTarget := make(map[string]string)    // gear -> the Rack it is pinned to, when it names one
	declaredPorts := make(map[string]portDecl) // only gears that declare config.ports
	for _, g := range s.Gears {
		if g.Name == "" {
			return fmt.Errorf("gear name required")
		}
		if !isValidName(g.Name) {
			return fmt.Errorf("invalid gear name: %s", g.Name)
		}
		if gearNames[g.Name] {
			return fmt.Errorf("duplicate gear name: %s", g.Name)
		}
		gearNames[g.Name] = true
		if target, ok := g.Deploy.(string); ok {
			deployTarget[g.Name] = target
		}

		if g.Type == "" {
			return fmt.Errorf("gear %s requires type", g.Name)
		}
		pd, declared := portsFromConfig(g.Config)
		if declared {
			declaredPorts[g.Name] = pd
		}
		if err := validateTaps(g, pd, declared); err != nil {
			return err
		}

		// Deploy Target Validation
		// 'deploy' can be string (referencing rack/group) or complex.
		// For Phase 3, we support string references basically.
		// Only validate against scenario-defined racks/groups if scenario has explicit racks.
		// Otherwise, defer to registry validation at import time.
		if g.Deploy != nil {
			target, ok := g.Deploy.(string)
			if ok && hasExplicitRacks {
				if !rackNames[target] && !groups[target] {
					return fmt.Errorf("gear %s deploys to unknown target '%s'", g.Name, target)
				}
			}
		}
	}

	// A reader of events names the gear it reads. A wrong name would never fail:
	// the reader would wait for events that nothing publishes.
	for _, g := range s.Gears {
		for _, source := range eventSources(g.Config) {
			if !gearNames[source] {
				return fmt.Errorf("gear %s reads the events of unknown gear '%s'", g.Name, source)
			}
		}
	}

	// 3. Validate Wires
	for i, w := range s.Wires {
		if w.From == "" || w.To == "" {
			return fmt.Errorf("wire %d missing endpoints", i)
		}
		if !isValidPortRef(w.From) {
			return fmt.Errorf("invalid wire source: %s", w.From)
		}
		if !isValidPortRef(w.To) {
			return fmt.Errorf("invalid wire target: %s", w.To)
		}

		// Fail loud on topology inconsistencies before runtime: the subscriber
		// subject is built as flux.msg.<rack>.<gear>.<port>, while a gear emits
		// on its own <rack>.<gear>.<declared-port>. A wire that names a rack or
		// gear that does not exist, or a port a gear does not declare, would
		// otherwise wire up to a subject nobody publishes to and stall silently
		// (see the bento "gear.port"-as-portname class of bug).
		fromRack, fromGear, fromPort := splitPortRef(w.From)
		toRack, toGear, toPort := splitPortRef(w.To)
		switch w.Lane {
		case "", LaneHot, LaneGuaranteed:
		default:
			return fmt.Errorf("wire %q: unknown lane %q (use %q or %q)", w.From, w.Lane, LaneHot, LaneGuaranteed)
		}
		if w.Lane == LaneHot {
			srcRack, dstRack := firstNonEmpty(fromRack, deployTarget[fromGear]), firstNonEmpty(toRack, deployTarget[toGear])
			if srcRack != "" && dstRack != "" && srcRack != dstRack {
				return fmt.Errorf("wire %q -> %q: a hot wire stays inside one Rack, and this one runs from %q to %q", w.From, w.To, srcRack, dstRack)
			}
		}
		if w.RetryWait != "" {
			if d, err := time.ParseDuration(w.RetryWait); err != nil || d <= 0 || d > MaxRetryWait {
				return fmt.Errorf("wire %q -> %q: retry_wait must be a positive duration of at most %s, got %q", w.From, w.To, MaxRetryWait, w.RetryWait)
			}
			srcRack, dstRack := firstNonEmpty(fromRack, deployTarget[fromGear]), firstNonEmpty(toRack, deployTarget[toGear])
			if w.Lane == LaneHot || (w.Lane == "" && srcRack == dstRack) {
				return fmt.Errorf("wire %q -> %q: retry_wait needs the guaranteed lane, a hot wire delivers a message once", w.From, w.To)
			}
		}
		if fromRack != "" && !rackNames[fromRack] && !groups[fromRack] {
			return fmt.Errorf("wire %q: source rack %q is not defined", w.From, fromRack)
		}
		if toRack != "" && !rackNames[toRack] && !groups[toRack] {
			return fmt.Errorf("wire %q: target rack %q is not defined", w.To, toRack)
		}
		if !gearNames[fromGear] {
			return fmt.Errorf("wire %q: source gear %q is not defined", w.From, fromGear)
		}
		if !gearNames[toGear] {
			return fmt.Errorf("wire %q: target gear %q is not defined", w.To, toGear)
		}
		if pd, ok := declaredPorts[fromGear]; ok && len(pd.outputs) > 0 && !pd.outputs[fromPort] {
			return fmt.Errorf("wire %q: gear %q has no declared output port %q (declared outputs: %s)",
				w.From, fromGear, fromPort, sortedKeys(pd.outputs))
		}
		if pd, ok := declaredPorts[toGear]; ok && len(pd.inputs) > 0 && !pd.inputs[toPort] {
			return fmt.Errorf("wire %q: gear %q has no declared input port %q (declared inputs: %s)",
				w.To, toGear, toPort, sortedKeys(pd.inputs))
		}
	}

	return nil
}

// validateTaps checks the taps a gear declares. A gear that declares its ports
// can be tapped only on those ports, or on in and out.
func validateTaps(g GearSpec, pd portDecl, declared bool) error {
	for _, port := range sortedTapPorts(g.Taps) {
		t := g.Taps[port]
		if !isValidName(port) {
			return fmt.Errorf("gear %s: invalid tap port name %q", g.Name, port)
		}
		if t == nil {
			return fmt.Errorf("gear %s: taps.%s needs a keep", g.Name, port)
		}
		if d, err := time.ParseDuration(t.Keep); err != nil || d <= 0 {
			return fmt.Errorf("gear %s: taps.%s.keep must be a positive duration, got %q", g.Name, port, t.Keep)
		}
		if declared && port != "in" && port != "out" && !pd.inputs[port] && !pd.outputs[port] {
			return fmt.Errorf("gear %s taps port %q, which it does not declare", g.Name, port)
		}
	}
	return nil
}

// portDecl holds the input and output port names a gear explicitly declares in
// its config.ports block (e.g. the bento gear). Empty sets mean "not declared",
// in which case ports are not cross-checked (io/codec/conductor use implicit or
// dynamic ports the scenario layer cannot enumerate).
type portDecl struct {
	inputs  map[string]bool
	outputs map[string]bool
}

// eventSources returns the gears that a config reads events from, without the
// Rack of a "rack.gear" reference.
func eventSources(config map[string]any) []string {
	ports, ok := config["ports"].(map[string]any)
	if !ok {
		return nil
	}
	entries, ok := ports["events"].([]any)
	if !ok {
		return nil
	}
	var sources []string
	for _, entry := range entries {
		e, ok := entry.(map[string]any)
		if !ok {
			continue
		}
		ref, _ := e["gear"].(string)
		if _, gear, dotted := strings.Cut(ref, "."); dotted {
			ref = gear
		}
		if ref != "" {
			sources = append(sources, ref)
		}
	}
	return sources
}

// portsFromConfig extracts a gear's declared ports from config.ports, tolerating
// both map[string]any and map[any]any (yaml v2/v3) shapes. It returns ok=false
// when no ports block is present.
func portsFromConfig(cfg map[string]any) (portDecl, bool) {
	raw, ok := cfg["ports"]
	if !ok {
		return portDecl{}, false
	}
	pd := portDecl{inputs: map[string]bool{}, outputs: map[string]bool{}}
	collect := func(key string, dst map[string]bool) {
		var list any
		switch m := mapValue(raw).(type) {
		case map[string]any:
			list = m[key]
		default:
			return
		}
		if items, ok := list.([]any); ok {
			for _, it := range items {
				if s, ok := it.(string); ok && s != "" {
					dst[s] = true
				}
			}
		}
	}
	collect("inputs", pd.inputs)
	collect("outputs", pd.outputs)
	if len(pd.inputs) == 0 && len(pd.outputs) == 0 {
		return portDecl{}, false
	}
	return pd, true
}

// mapValue normalizes a map[any]any to map[string]any so the ports block reads
// the same regardless of the yaml decoder in play.
func mapValue(v any) any {
	if m, ok := v.(map[any]any); ok {
		out := make(map[string]any, len(m))
		for k, val := range m {
			if ks, ok := k.(string); ok {
				out[ks] = val
			}
		}
		return out
	}
	return v
}

// splitPortRef splits a wire endpoint into (rack, gear, port), matching the
// runtime's parsePortRef. Segments are dot-free, so the level is set by segment
// count: "gear.port" -> ("", gear, port); "rack.gear.port" -> (rack, gear, port).
func splitPortRef(ref string) (rack, gear, port string) {
	parts := strings.Split(ref, ".")
	switch len(parts) {
	case 2:
		return "", parts[0], parts[1]
	case 3:
		return parts[0], parts[1], parts[2]
	default:
		return "", parts[0], strings.Join(parts[1:], ".")
	}
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

var nameRegex = regexp.MustCompile(`^[a-z0-9_-]+$`)

// A wire endpoint is "gear.port" or "rack.gear.port": two or three dot-free
// segments. Port names may NOT contain dots — dots are pure level
// separators — so three-level addressing is unambiguous by segment count.
var portRefRegex = regexp.MustCompile(`^[a-z0-9_-]+\.[a-z0-9_-]+(\.[a-z0-9_-]+)?$`)

func isValidName(s string) bool {
	return nameRegex.MatchString(s)
}

func isValidPortRef(s string) bool {
	return portRefRegex.MatchString(s)
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}
