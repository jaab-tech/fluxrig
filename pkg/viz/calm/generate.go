// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

// Package calm generates a CALM architecture from a scenario: one document per
// scenario, drawn from the same topology model as the LikeC4 generator.
//
// The document uses the standard node types of CALM, so any CALM tool knows
// them: a Rack and the Mixer are `system` nodes, a gear is a `service`, a zone
// is a `network`, and the outside of a socket is an `actor`. What is fluxrig's
// own (the kind of a node, a gear's type and category, the name a Rack answers
// to) is in the `metadata` of each node, under the key "fluxrig". A gear runs
// in its Rack, which CALM says with `deployed-in`; a zone holds its Racks with
// `composed-of`.
package calm

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/jaab-tech/fluxrig/pkg/viz/topology"
)

// SchemaURL is the CALM release the generated document is written for. Moving
// to another release is a deliberate change of this constant.
const SchemaURL = "https://calm.finos.org/release/1.3/meta/calm.json"

// MetadataKey is the key under which every node and relationship carries what is
// fluxrig's own.
const MetadataKey = "fluxrig"

// The kinds a node can have, in metadata.fluxrig.kind. A console that colours a
// node by the state of what it stands for reads this.
const (
	KindMixer    = "mixer"
	KindZone     = "zone"
	KindRack     = "rack"
	KindGear     = "gear"
	KindGlobal   = "global-gears"
	KindExternal = "external"
	KindMissing  = "missing"
	KindMissingC = "unresolved-endpoints"
)

// The node types of CALM that the generator uses.
const (
	nodeSystem  = "system"
	nodeService = "service"
	nodeNetwork = "network"
	nodeActor   = "actor"
)

// protocolTCP is the CALM protocol of a socket. The bus between a Rack and the
// Mixer is not in the protocol enumeration of CALM, so it goes in metadata.
const protocolTCP = "TCP"

// Architecture is a CALM architecture document.
type Architecture struct {
	Schema        string         `json:"$schema"`
	UniqueID      string         `json:"unique-id"`
	Name          string         `json:"name"`
	Description   string         `json:"description"`
	Metadata      map[string]any `json:"metadata,omitempty"`
	Nodes         []Node         `json:"nodes"`
	Relationships []Relationship `json:"relationships"`
}

// Node is a CALM node.
type Node struct {
	UniqueID    string         `json:"unique-id"`
	NodeType    string         `json:"node-type"`
	Name        string         `json:"name"`
	Description string         `json:"description"`
	Metadata    map[string]any `json:"metadata,omitempty"`
}

// Relationship is a CALM relationship.
type Relationship struct {
	UniqueID    string           `json:"unique-id"`
	Description string           `json:"description,omitempty"`
	Type        RelationshipType `json:"relationship-type"`
	Protocol    string           `json:"protocol,omitempty"`
	Metadata    map[string]any   `json:"metadata,omitempty"`
}

// RelationshipType is the variant of a relationship: exactly one field is set.
type RelationshipType struct {
	Connects   *Connects  `json:"connects,omitempty"`
	DeployedIn *Container `json:"deployed-in,omitempty"`
	ComposedOf *Container `json:"composed-of,omitempty"`
}

// Connects joins two nodes.
type Connects struct {
	Source      NodeRef `json:"source"`
	Destination NodeRef `json:"destination"`
}

// NodeRef names a node of a relationship.
type NodeRef struct {
	Node string `json:"node"`
}

// Container says which nodes a container holds, for `deployed-in` and
// `composed-of`.
type Container struct {
	Container string   `json:"container"`
	Nodes     []string `json:"nodes"`
}

// ids hands out the unique-id of each node and relationship. A name is kept as
// it is when it is free, so a Rack is found by the name it answers to; a name
// that is taken gets a suffix.
type ids struct{ used map[string]bool }

func newIDs() *ids { return &ids{used: map[string]bool{}} }

func (s *ids) claim(base string) string {
	base = strings.TrimSpace(base)
	if base == "" {
		base = "unnamed"
	}
	if !s.used[base] {
		s.used[base] = true
		return base
	}
	for i := 2; ; i++ {
		cand := fmt.Sprintf("%s-%d", base, i)
		if !s.used[cand] {
			s.used[cand] = true
			return cand
		}
	}
}

// Generate builds the CALM architecture of a scenario, and reports every
// irregularity it found, as the LikeC4 generator does. It never fails on a
// merely broken topology: a wire endpoint that no gear defines becomes a node of
// kind "missing".
func Generate(sc *topology.Scenario, manifestFor topology.ManifestLookup) (*Architecture, []string, error) {
	if sc == nil {
		return nil, nil, fmt.Errorf("calm: nil scenario")
	}
	m := topology.Build(sc, manifestFor)
	g := &generator{sc: sc, m: m, ids: newIDs()}
	return g.build(), m.Problems, nil
}

// Marshal writes the document as indented JSON, with no HTML escaping and a
// final newline.
func Marshal(a *Architecture) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetIndent("", "  ")
	enc.SetEscapeHTML(false)
	if err := enc.Encode(a); err != nil {
		return nil, fmt.Errorf("calm: encode: %w", err)
	}
	return buf.Bytes(), nil
}

type generator struct {
	sc  *topology.Scenario
	m   *topology.Model
	ids *ids

	nodes []Node
	rels  []Relationship

	zoneID      map[string]string // model zone id -> CALM unique-id
	containerID map[string]string // model container id -> CALM unique-id
	gearID      map[string]string // gear name -> CALM unique-id
	extID       map[string]string // model external id -> CALM unique-id
	mixerID     string
}

func (g *generator) build() *Architecture {
	g.zoneID = map[string]string{}
	g.containerID = map[string]string{}
	g.gearID = map[string]string{}
	g.extID = map[string]string{}

	g.addMixer()
	g.addZones()
	g.addContainers()
	g.addGears()
	g.addExternals()
	g.addContainment()
	g.addWires()
	g.addSockets()
	g.addBus()

	name := g.m.ScenarioName
	return &Architecture{
		Schema:      SchemaURL,
		UniqueID:    g.ids.claim("scenario-" + slug(name)),
		Name:        name,
		Description: "The topology of the fluxrig scenario " + name + ", generated from the scenario file.",
		Metadata: map[string]any{MetadataKey: map[string]any{
			"scenario": name,
			"version":  g.sc.Meta.Version,
		}},
		Nodes:         g.nodes,
		Relationships: g.rels,
	}
}

func fluxrig(kind string, extra map[string]any) map[string]any {
	inner := map[string]any{"kind": kind}
	for k, v := range extra {
		if v != nil && v != "" {
			inner[k] = v
		}
	}
	return map[string]any{MetadataKey: inner}
}

func (g *generator) addMixer() {
	if g.m.MixerID == "" {
		return
	}
	g.mixerID = g.ids.claim("mixer")
	g.nodes = append(g.nodes, Node{
		UniqueID: g.mixerID, NodeType: nodeSystem, Name: "Mixer",
		Description: "The control plane: enrollment, scenario deployment and telemetry. Each Rack connects outbound to its embedded bus.",
		Metadata:    fluxrig(KindMixer, nil),
	})
}

func (g *generator) addZones() {
	for _, z := range g.m.Zones {
		id := g.ids.claim("zone-" + slug(z.Path))
		g.zoneID[z.ID] = id
		g.nodes = append(g.nodes, Node{
			UniqueID: id, NodeType: nodeNetwork, Name: z.Title,
			Description: "A zone that groups Racks by their placement labels.",
			Metadata:    fluxrig(KindZone, nil),
		})
	}
}

func (g *generator) rackLabels(name string) map[string]string {
	for _, r := range g.sc.Racks {
		if r.Name == name || (r.Name == "" && r.Group == name) {
			return r.Labels
		}
	}
	return nil
}

func (g *generator) addContainers() {
	for _, c := range g.m.Containers {
		switch {
		case c.IsRack:
			id := g.ids.claim(c.Title)
			g.containerID[c.ID] = id
			labels := g.rackLabels(c.Title)
			extra := map[string]any{"rack": c.Title, "labels": nilIfEmpty(labels)}
			g.nodes = append(g.nodes, Node{
				UniqueID: id, NodeType: nodeSystem, Name: c.Title, Description: c.Desc,
				Metadata: fluxrig(KindRack, extra),
			})
		case c.ID == topology.GlobalContainerID:
			id := g.ids.claim("global-gears")
			g.containerID[c.ID] = id
			g.nodes = append(g.nodes, Node{
				UniqueID: id, NodeType: nodeSystem, Name: c.Title, Description: c.Desc,
				Metadata: fluxrig(KindGlobal, nil),
			})
		case c.ID == topology.MissingContainerID:
			id := g.ids.claim("unresolved-endpoints")
			g.containerID[c.ID] = id
			g.nodes = append(g.nodes, Node{
				UniqueID: id, NodeType: nodeSystem, Name: c.Title, Description: c.Desc,
				Metadata: fluxrig(KindMissingC, nil),
			})
		}
	}
}

func (g *generator) gearLabels(name string) map[string]string {
	for _, gr := range g.sc.Gears {
		if gr.Name == name {
			return gr.Labels
		}
	}
	return nil
}

// rackOf is the name of the Rack a gear is deployed to, or "" for a gear with no
// deploy target and for one whose target is not a Rack.
func (g *generator) rackOf(n *topology.GearNode) string {
	for _, c := range g.m.Containers {
		if c.ID == n.Parent && c.IsRack {
			return c.Title
		}
	}
	return ""
}

func (g *generator) addGears() {
	for _, name := range g.m.Order {
		n := g.m.Gears[name]
		id := g.ids.claim(n.Name)
		g.gearID[name] = id
		kind := KindGear
		desc := n.Doc
		extra := map[string]any{
			"gear":      n.Name,
			"gear_type": n.Type,
			"category":  categoryOf(n.Kind),
			"rack":      g.rackOf(n),
			"docs":      n.DocURL,
			"labels":    nilIfEmpty(g.gearLabels(name)),
			"io":        ifTrue(n.IsIO),
			"global":    ifTrue(n.Parent == topology.GlobalContainerID),
		}
		if len(n.Loops) > 0 {
			extra["self_wires"] = n.Loops
		}
		if n.Missing {
			kind = KindMissing
			desc = "Referenced by a wire, and defined by no gear of the scenario."
		}
		if desc == "" {
			desc = describeGear(n)
		}
		g.nodes = append(g.nodes, Node{
			UniqueID: id, NodeType: nodeService, Name: n.Name, Description: desc,
			Metadata: fluxrig(kind, extra),
		})
	}
}

func (g *generator) addExternals() {
	for _, e := range g.m.Externals {
		id := g.ids.claim("external-" + e.Gear)
		g.extID[e.ID] = id
		g.nodes = append(g.nodes, Node{
			UniqueID: id, NodeType: nodeActor, Name: e.Title, Description: e.Desc,
			Metadata: fluxrig(KindExternal, map[string]any{"gear": e.Gear, "inbound": e.Inbound}),
		})
		gear := g.gearID[e.Gear]
		src, dst := id, gear
		if !e.Inbound {
			src, dst = gear, id
		}
		if !e.Socket {
			// Only the labels name this far side: the scenario knows no
			// address and no protocol for it, so the relationship claims none.
			g.rels = append(g.rels, Relationship{
				UniqueID:    g.ids.claim("far-side-" + e.Gear),
				Description: e.Label,
				Type:        RelationshipType{Connects: connects(src, dst)},
				Metadata:    fluxrig("far_side", map[string]any{"gear": e.Gear}),
			})
			continue
		}
		g.rels = append(g.rels, Relationship{
			UniqueID:    g.ids.claim("socket-" + e.Gear),
			Description: e.Label,
			Type:        RelationshipType{Connects: connects(src, dst)},
			Protocol:    protocolTCP,
			Metadata:    fluxrig("socket", map[string]any{"gear": e.Gear}),
		})
	}
}

// addContainment writes the relationships that nest nodes: a zone holds its
// Racks, a Rack holds the gears deployed to it, and the two synthetic
// containers hold the global and the unresolved gears.
func (g *generator) addContainment() {
	// zones hold the zones of the level below, their Racks, the external
	// endpoints their labels place there, and the Mixer when the scenario
	// places it.
	byZone := map[string][]string{}
	zoneOrder := make([]string, 0, len(g.m.Zones))
	for _, z := range g.m.Zones {
		zoneOrder = append(zoneOrder, z.ID)
	}
	add := func(zone, node string) {
		byZone[zone] = append(byZone[zone], node)
	}
	for _, z := range g.m.Zones {
		if z.Parent != "" {
			add(z.Parent, g.zoneID[z.ID])
		}
	}
	for _, e := range g.m.Externals {
		if e.Zone != "" {
			add(e.Zone, g.extID[e.ID])
		}
	}
	for _, c := range g.m.Containers {
		if c.IsRack && c.Zone != "" {
			add(c.Zone, g.containerID[c.ID])
		}
	}
	if g.m.MixerID != "" && g.m.MixerZone != "" {
		add(g.m.MixerZone, g.mixerID)
	}
	for _, z := range zoneOrder {
		if len(byZone[z]) == 0 {
			continue
		}
		g.rels = append(g.rels, Relationship{
			UniqueID: g.ids.claim("compose-" + g.zoneID[z]),
			Type:     RelationshipType{ComposedOf: &Container{Container: g.zoneID[z], Nodes: byZone[z]}},
		})
	}

	// containers hold their gears.
	for _, c := range g.m.Containers {
		var members []string
		for _, name := range g.m.Order {
			if g.m.Gears[name].Parent == c.ID {
				members = append(members, g.gearID[name])
			}
		}
		if len(members) == 0 {
			continue
		}
		id := g.containerID[c.ID]
		rel := Relationship{UniqueID: g.ids.claim("hold-" + id)}
		if c.IsRack {
			rel.UniqueID = g.ids.claim("deploy-" + id)
			rel.Type = RelationshipType{DeployedIn: &Container{Container: id, Nodes: members}}
		} else {
			rel.Type = RelationshipType{ComposedOf: &Container{Container: id, Nodes: members}}
		}
		g.rels = append(g.rels, rel)
	}
}

func (g *generator) addWires() {
	for _, w := range g.m.Wires {
		if w.Loop {
			continue // a gear wired to itself is a note on the gear, not a relationship
		}
		desc := w.FromPort + " -> " + w.ToPort
		g.rels = append(g.rels, Relationship{
			UniqueID:    g.ids.claim("wire-" + w.FromGear + "-" + w.ToGear),
			Description: desc,
			Type:        RelationshipType{Connects: connects(g.gearID[w.FromGear], g.gearID[w.ToGear])},
			Metadata: fluxrig("wire", map[string]any{
				"from": w.FromGear, "from_port": w.FromPort, "to": w.ToGear, "to_port": w.ToPort,
			}),
		})
	}
}

// addSockets writes the sockets whose two ends are gears of this scenario: one
// relationship, from the client to the server.
func (g *generator) addSockets() {
	for _, s := range g.m.Sockets {
		g.rels = append(g.rels, Relationship{
			UniqueID:    g.ids.claim("socket-" + s.From + "-" + s.To),
			Description: s.Label,
			Type:        RelationshipType{Connects: connects(g.gearID[s.From], g.gearID[s.To])},
			Protocol:    protocolTCP,
			Metadata:    fluxrig("socket", map[string]any{"client": s.From, "server": s.To}),
		})
	}
}

// addBus connects each Rack to the Mixer. The bus is not a protocol of CALM, so
// it is named in metadata.
func (g *generator) addBus() {
	if g.mixerID == "" {
		return
	}
	for _, c := range g.m.Containers {
		if !c.IsRack {
			continue
		}
		id := g.containerID[c.ID]
		g.rels = append(g.rels, Relationship{
			UniqueID:    g.ids.claim("bus-" + id),
			Description: "The Rack connects outbound to the Mixer's bus",
			Type:        RelationshipType{Connects: connects(id, g.mixerID)},
			Metadata:    fluxrig("bus", map[string]any{"transport": "NATS", "direction": "outbound"}),
		})
	}
}

func connects(src, dst string) *Connects {
	return &Connects{Source: NodeRef{Node: src}, Destination: NodeRef{Node: dst}}
}

func nilIfEmpty(m map[string]string) any {
	if len(m) == 0 {
		return nil
	}
	return m
}

func ifTrue(b bool) any {
	if b {
		return true
	}
	return nil
}

// categoryOf names the category of a gear from the kind the model gave it.
func categoryOf(kind string) string {
	switch kind {
	case topology.KindIO:
		return "io"
	case topology.KindCodec:
		return "codec"
	case topology.KindMissing:
		return "missing"
	default:
		return "logic"
	}
}

func describeGear(n *topology.GearNode) string {
	if n.Type == "" {
		return "A gear of the scenario."
	}
	return "A gear of type " + n.Type + "."
}

// slug turns a name into lowercase words joined by "-", for a unique-id.
func slug(s string) string {
	var b strings.Builder
	dash := false
	for _, r := range strings.ToLower(s) {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			b.WriteRune(r)
			dash = false
		default:
			if !dash && b.Len() > 0 {
				b.WriteByte('-')
				dash = true
			}
		}
	}
	return strings.TrimRight(b.String(), "-")
}
