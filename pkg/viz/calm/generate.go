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
//
// What a node offers or uses to talk to another node is an `interface` of that
// node, as CALM 1.4 asks: a gear has one interface for each port a wire names,
// an I/O gear has one for its socket, and the Mixer has one for its bus. The
// protocol is a property of the interface, and a `connects` relationship names
// the interfaces it joins.
package calm

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"strconv"
	"strings"

	"github.com/jaab-tech/fluxrig/pkg/viz/topology"
)

// SchemaURL is the CALM release the generated document is written for. Moving
// to another release is a deliberate change of this constant.
const SchemaURL = "https://calm.finos.org/release/1.4/meta/calm.json"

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

// The kinds an interface can have, in its `type`.
const (
	InterfacePort   = "port"   // a port of a gear, named by a wire
	InterfaceSocket = "socket" // the TCP socket of an I/O gear
	InterfaceBus    = "bus"    // the Mixer's bus, which every Rack connects to
)

// The protocols the generator names on an interface. A socket is TCP, TLS when
// the gear enables it, and mTLS when it also asks the client for a certificate.
const (
	protocolTCP  = "TCP"
	protocolTLS  = "TLS"
	protocolMTLS = "mTLS"
	protocolNATS = "NATS"
)

// The roles of a socket or bus interface: the server listens, the client opens
// the connection.
const (
	roleServer = "server"
	roleClient = "client"
)

// The directions of a port interface.
const (
	directionIn    = "in"
	directionOut   = "out"
	directionInOut = "inout"
)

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
	UniqueID    string      `json:"unique-id"`
	NodeType    string      `json:"node-type"`
	Name        string      `json:"name"`
	Description string      `json:"description"`
	Interfaces  []Interface `json:"interfaces,omitempty"`
	// Controls are the controls of the node, by key. Only the Mixer has them,
	// and only with its audit trail on.
	Controls map[string]Control `json:"controls,omitempty"`
	Metadata map[string]any     `json:"metadata,omitempty"`
}

// Interface is an interface of a node, in the open form of CALM
// (`interface-type`): a unique-id and the properties that describe it. Type is
// one of the Interface constants. A port has a Name and a Direction. A socket
// has a Role, a Protocol, and the Host and Port it listens on or connects to;
// Address holds the configured address when it is not a host and a numeric
// port. The bus has a Role and a Protocol.
type Interface struct {
	UniqueID  string `json:"unique-id"`
	Type      string `json:"type"`
	Name      string `json:"name,omitempty"`
	Direction string `json:"direction,omitempty"`
	Role      string `json:"role,omitempty"`
	Protocol  string `json:"protocol,omitempty"`
	Host      string `json:"host,omitempty"`
	Port      int    `json:"port,omitempty"`
	Address   string `json:"address,omitempty"`

	// MessageSpec is the specification of the messages on an ISO 8583 socket.
	MessageSpec *MessageSpec `json:"message-specification,omitempty"`
	// DefinitionURL and Config describe the same socket in the form of
	// ISO8583TCPURL, for a CALM tool that reads interface definitions.
	DefinitionURL string          `json:"definition-url,omitempty"`
	Config        *EndpointConfig `json:"config,omitempty"`
}

// Relationship is a CALM relationship.
type Relationship struct {
	UniqueID    string           `json:"unique-id"`
	Description string           `json:"description,omitempty"`
	Type        RelationshipType `json:"relationship-type"`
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

// NodeRef names a node of a relationship, and the interfaces of that node the
// relationship uses.
type NodeRef struct {
	Node       string   `json:"node"`
	Interfaces []string `json:"interfaces,omitempty"`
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
func Generate(sc *topology.Scenario, manifestFor topology.ManifestLookup, opts ...Option) (*Architecture, []string, error) {
	if sc == nil {
		return nil, nil, fmt.Errorf("calm: nil scenario")
	}
	m := topology.Build(sc, manifestFor)
	g := &generator{sc: sc, m: m, ids: newIDs()}
	for _, o := range opts {
		o(g)
	}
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

	specs         SpecLookup // nil when the caller reads no specs
	mixerControls map[string]Control

	nodes []Node
	rels  []Relationship

	zoneID      map[string]string // model zone id -> CALM unique-id
	containerID map[string]string // model container id -> CALM unique-id
	gearID      map[string]string // gear name -> CALM unique-id
	extID       map[string]string // model external id -> CALM unique-id
	mixerID     string
	mixerBusID  string            // unique-id of the Mixer's bus interface
	portID      map[string]string // "<gear>\x00<port>" -> unique-id of the port interface
	socketID    map[string]string // gear name -> unique-id of its socket interface
}

func (g *generator) build() *Architecture {
	g.zoneID = map[string]string{}
	g.containerID = map[string]string{}
	g.gearID = map[string]string{}
	g.extID = map[string]string{}
	g.portID = map[string]string{}
	g.socketID = map[string]string{}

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
	g.mixerBusID = g.ids.claim(g.mixerID + "-bus")
	g.nodes = append(g.nodes, Node{
		UniqueID: g.mixerID, NodeType: nodeSystem, Name: "Mixer",
		Description: "The control plane: enrollment, scenario deployment and telemetry. Each Rack connects outbound to its embedded bus.",
		Interfaces: []Interface{{
			UniqueID: g.mixerBusID, Type: InterfaceBus, Role: roleServer, Protocol: protocolNATS,
		}},
		Controls: g.mixerControls,
		Metadata: fluxrig(KindMixer, nil),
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
			Interfaces: g.gearInterfaces(n, id),
			Metadata:   fluxrig(kind, extra),
		})
	}
}

// gearInterfaces lists the interfaces of a gear: one for each of its ports that
// a wire names, in the order the wires name them, and then the socket of an I/O
// gear. A port that wires use in both directions is "inout".
func (g *generator) gearInterfaces(n *topology.GearNode, id string) []Interface {
	var out []Interface
	at := map[string]int{} // port name -> index in out
	port := func(name, direction string) {
		if i, ok := at[name]; ok {
			if out[i].Direction != direction {
				out[i].Direction = directionInOut
			}
			return
		}
		uid := g.ids.claim(id + "-" + name)
		g.portID[portKey(n.Name, name)] = uid
		at[name] = len(out)
		out = append(out, Interface{UniqueID: uid, Type: InterfacePort, Name: name, Direction: direction})
	}
	for _, w := range g.m.Wires {
		if w.FromGear == n.Name {
			port(w.FromPort, directionOut)
		}
		if w.ToGear == n.Name {
			port(w.ToPort, directionIn)
		}
	}
	if s, ok := g.socketInterface(n, id); ok {
		out = append(out, s)
	}
	return out
}

func portKey(gear, port string) string { return gear + "\x00" + port }

// socketInterface describes the socket of an I/O gear from its configuration:
// the role, the protocol, and the address it listens on or connects to. A gear
// with no recognizable mode gets none, as it gets no far side: the generator
// does not guess the direction of a connection.
func (g *generator) socketInterface(n *topology.GearNode, id string) (Interface, bool) {
	if !n.IsIO {
		return Interface{}, false
	}
	cfg := g.gearConfig(n.Name)
	mode, _ := cfg["mode"].(string)
	var addr string
	switch mode {
	case roleServer:
		addr = firstString(cfg, "bind", "listen")
	case roleClient:
		addr = firstString(cfg, "connect")
	default:
		return Interface{}, false
	}
	s := Interface{
		UniqueID: g.ids.claim(id + "-socket"),
		Type:     InterfaceSocket,
		Role:     mode,
		Protocol: socketProtocol(cfg),
	}
	if host, port, ok := hostPort(addr); ok {
		s.Host, s.Port = host, port
	} else {
		s.Address = addr
	}
	g.describeMessages(&s, n, cfg)
	g.socketID[n.Name] = s.UniqueID
	return s, true
}

func (g *generator) gearConfig(name string) map[string]any {
	for _, gr := range g.sc.Gears {
		if gr.Name == name {
			return gr.Config
		}
	}
	return nil
}

func firstString(cfg map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := cfg[k].(string); ok && v != "" {
			return v
		}
	}
	return ""
}

// socketProtocol reads the `tls` block of an I/O gear: TLS when it is enabled,
// mTLS when the gear also verifies a client certificate, TCP otherwise.
func socketProtocol(cfg map[string]any) string {
	tls, _ := cfg["tls"].(map[string]any)
	if on, _ := tls["enabled"].(bool); !on {
		return protocolTCP
	}
	if auth, _ := tls["client_auth"].(bool); auth {
		return protocolMTLS
	}
	return protocolTLS
}

// hostPort splits an address into a host and a numeric port. The host is empty
// for an address that binds every interface (":8583", "0.0.0.0:8583"). It
// reports false for an address that is not in that form, for example one that
// still holds a placeholder.
func hostPort(addr string) (string, int, bool) {
	host, p, err := net.SplitHostPort(addr)
	if err != nil {
		return "", 0, false
	}
	port, err := strconv.Atoi(p)
	if err != nil || port < 1 || port > 65535 {
		return "", 0, false
	}
	switch host {
	case "0.0.0.0", "::":
		host = ""
	}
	return host, port, true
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
		// The far side is a node with no interface of its own: the socket is
		// described once, on the gear that owns it.
		gearRef := NodeRef{Node: gear}
		if e.Socket {
			gearRef = g.socketRef(e.Gear)
		}
		src, dst := NodeRef{Node: id}, gearRef
		if !e.Inbound {
			src, dst = gearRef, NodeRef{Node: id}
		}
		if !e.Socket {
			// Only the labels name this far side: the scenario knows no
			// address and no protocol for it, so the relationship claims none.
			g.rels = append(g.rels, Relationship{
				UniqueID:    g.ids.claim("far-side-" + e.Gear),
				Description: e.Label,
				Type:        RelationshipType{Connects: &Connects{Source: src, Destination: dst}},
				Metadata:    fluxrig("far_side", map[string]any{"gear": e.Gear}),
			})
			continue
		}
		g.rels = append(g.rels, Relationship{
			UniqueID:    g.ids.claim("socket-" + e.Gear),
			Description: e.Label,
			Type:        RelationshipType{Connects: &Connects{Source: src, Destination: dst}},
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
			Type: RelationshipType{Connects: &Connects{
				Source:      g.portRef(w.FromGear, w.FromPort),
				Destination: g.portRef(w.ToGear, w.ToPort),
			}},
			Metadata: fluxrig("wire", map[string]any{
				"from": w.FromGear, "from_port": w.FromPort, "to": w.ToGear, "to_port": w.ToPort,
			}),
		})
	}
}

// portRef names a gear and the interface of one of its ports.
func (g *generator) portRef(gear, port string) NodeRef {
	ref := NodeRef{Node: g.gearID[gear]}
	if id, ok := g.portID[portKey(gear, port)]; ok {
		ref.Interfaces = []string{id}
	}
	return ref
}

// socketRef names a gear and the interface of its socket.
func (g *generator) socketRef(gear string) NodeRef {
	ref := NodeRef{Node: g.gearID[gear]}
	if id, ok := g.socketID[gear]; ok {
		ref.Interfaces = []string{id}
	}
	return ref
}

// addSockets writes the sockets whose two ends are gears of this scenario: one
// relationship, from the client's socket to the server's.
func (g *generator) addSockets() {
	for _, s := range g.m.Sockets {
		g.rels = append(g.rels, Relationship{
			UniqueID:    g.ids.claim("socket-" + s.From + "-" + s.To),
			Description: s.Label,
			Type: RelationshipType{Connects: &Connects{
				Source: g.socketRef(s.From), Destination: g.socketRef(s.To),
			}},
			Metadata: fluxrig("socket", map[string]any{"client": s.From, "server": s.To}),
		})
	}
}

// addBus connects each Rack to the bus interface of the Mixer, which names the
// protocol. The metadata keeps the transport and the direction it always had.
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
			Type: RelationshipType{Connects: &Connects{
				Source:      NodeRef{Node: id},
				Destination: NodeRef{Node: g.mixerID, Interfaces: []string{g.mixerBusID}},
			}},
			Metadata: fluxrig("bus", map[string]any{"transport": protocolNATS, "direction": "outbound"}),
		})
	}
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
