// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

// Package topology reads a scenario leniently and resolves it into one model of
// its topology: Racks and groups as containers, zones from their labels, every
// gear placed, the sockets of the I/O gears, and the endpoints a wire names that
// no gear defines. The LikeC4 and CALM generators render from this one model, so
// the two descriptions of a scenario cannot drift apart.
package topology

import (
	"fmt"
	"sort"
	"strings"

	"github.com/jaab-tech/fluxrig/pkg/sdk"
)

// ManifestLookup returns a gear type's manifest, when this build knows it. The
// generator prefers the manifest for classification, doc links, and
// I/O detection; when a type is unknown (a cross-version or future gear), it
// falls back to name-prefix heuristics, so the visualizer stays lenient.
type ManifestLookup func(gearType string) (sdk.Manifest, bool)

// element kinds emitted in the specification block. Gears are classified by
// their type prefix so each family gets a distinct shape/color.
const (
	KindZone     = "zone"
	KindRack     = "rack"
	KindIO       = "io_gear"
	KindCodec    = "codec_gear"
	KindLogic    = "logic_gear"
	KindMissing  = "missing_gear"
	KindExternal = "external"
	KindMixer    = "mixer"
)

// ZoneLabelKey is the rack label whose value groups racks into visual zones
// (e.g. labels: {region: east} puts the rack inside a "region: east" zone).
// A rack's viz.group overrides it with an explicit zone name.
const ZoneLabelKey = "region"

// GearNode is one resolved gear (or a placeholder for a wire endpoint that
// references a gear the scenario does not define).
type GearNode struct {
	ID      string // sanitized LikeC4 identifier
	Name    string // original gear name
	Type    string // scenario gear type ("" for placeholders)
	Kind    string // LikeC4 element kind
	DocURL  string // public documentation URL for this gear type
	IsIO    bool   // an I/O terminus (bridges an external socket)
	Parent  string // container id ("" when the model has a single implicit scope)
	Doc     string
	Raw     string   // this gear's own YAML portion
	Tags    []string // viz tags
	Missing bool
	Loops   []string // self-wire annotations ("out -> in")
}

// WireEdge is one unidirectional wire between two gears.
type WireEdge struct {
	FromGear, FromPort string
	ToGear, ToPort     string
	Raw                string   // this wire's own YAML portion
	Tags               []string // viz tags
	Loop               bool     // self-wire (e.g. an I/O gear's echo loopback)
}

type Container struct {
	ID     string
	Title  string
	Desc   string
	Raw    string   // this rack/group's own YAML portion
	Zone   string   // enclosing zone id ("" for none)
	Tags   []string // label-derived tags
	IsRack bool     // true for racks/groups (they hold a Snake connection)
}

type Zone struct {
	ID    string
	Title string
}

// ExtNode is a synthetic element for the external side of an I/O gear's
// socket: every io_* gear bridges exactly one bidirectional socket, and the
// scenario config knows the address, so the model can show where traffic
// enters and leaves each Rack.
// SocketEdge is a socket whose two ends are both in this scenario: a client
// gear dialling an address a server gear in the same file listens on.
//
// Without this, each end produced its own "external" box and the same socket was
// drawn twice, once per side, with the counterparty shown as an anonymous
// outsider. In a multi-rack scenario that is most of the diagram.
type SocketEdge struct {
	From  string // client gear name
	To    string // server gear name
	Label string
}

type ExtNode struct {
	ID      string
	Title   string
	Desc    string
	Gear    string // owning gear name
	Inbound bool   // server mode: external dials the gear
	Label   string // relationship label (socket address)
}

// model is the intermediate graph the generator renders from.
type Model struct {
	ScenarioName string
	Zones        []Zone
	Containers   []Container
	Gears        map[string]*GearNode // by original gear name
	Order        []string             // gear names in declaration order
	Wires        []WireEdge
	Externals    []ExtNode
	Sockets      []SocketEdge // client gear -> server gear, both in this scenario
	MixerID      string       // "" when the scenario declares no racks
	MixerZone    string       // zone id hosting the Mixer, "" = outside every zone
	Problems     []string     // human-readable validation notes
}

const (
	GlobalContainerID  = "global_gears"
	MissingContainerID = "unresolved"
)

// Build resolves racks/groups into containers (grouped into zones by
// label or viz.group), places every gear, and normalizes wires, collecting
// problems instead of failing.
func Build(sc *Scenario, manifestFor ManifestLookup) *Model {
	m := &Model{
		ScenarioName: sc.Meta.Name,
		Gears:        make(map[string]*GearNode),
	}
	if m.ScenarioName == "" {
		m.ScenarioName = "scenario"
	}

	ids := NewIDSet()
	zoneByTitle := make(map[string]string) // zone title -> zone id

	claimZone := func(title string) string {
		if id, ok := zoneByTitle[title]; ok {
			return id
		}
		id := ids.Claim("zone_" + title)
		zoneByTitle[title] = id
		m.Zones = append(m.Zones, Zone{ID: id, Title: title})
		return id
	}

	// Containers from declared racks and groups, in declaration order.
	containerByTarget := make(map[string]string) // deploy target -> container id
	for _, r := range sc.Racks {
		title, desc := r.Name, "Rack"
		if title == "" {
			title, desc = r.Group, "Rack group"
		}
		// A rack's name says which process it is; its role says what it does
		// there. In a scenario with several, the second is what a reader is
		// actually trying to tell apart.
		if role := r.Labels["role"]; role != "" {
			desc += ": " + strings.ReplaceAll(role, "-", " ")
		}
		if title == "" {
			continue // defaults-only entry; contributes no container
		}
		c := Container{ID: ids.Claim(title), Title: title, Desc: desc, Raw: r.Raw, IsRack: true}

		// The zone label groups racks into a visual zone.
		if r.Labels[ZoneLabelKey] != "" {
			c.Zone = claimZone(ZoneLabelKey + ": " + r.Labels[ZoneLabelKey])
		}

		// Labels become diagram tags.
		c.Tags = labelTags(r.Labels)

		containerByTarget[title] = c.ID
		m.Containers = append(m.Containers, c)
	}

	needGlobal := false
	needMissing := false

	// Gears in declaration order.
	var ioGears []Gear
	for _, g := range sc.Gears {
		if g.Name == "" {
			m.Problems = append(m.Problems, "gear with empty name skipped")
			continue
		}
		node := &GearNode{
			ID:   ids.Claim(g.Name),
			Name: g.Name,
			Type: g.Type,
			Doc:  g.Doc,
			Raw:  g.Raw,
		}
		// Prefer the gear's manifest for classification, doc link,
		// and I/O detection; fall back to name-prefix heuristics for a type
		// this build does not know (a cross-version or future gear).
		if man, ok := manifestFor(g.Type); ok {
			node.Kind = categoryToKind(man.Category)
			node.DocURL = man.DocURL()
			node.IsIO = man.Terminus == sdk.TerminusIO
		} else {
			node.Kind = kindForType(g.Type)
			node.DocURL = docsBaseURL + "overview"
			node.IsIO = node.Kind == KindIO
		}
		node.Tags = labelTags(g.Labels)
		if target := g.DeployTarget(); target != "" {
			if cid, known := containerByTarget[target]; known {
				node.Parent = cid
			} else {
				// Deploy target not declared under racks: keep the gear
				// visible in its own implied container.
				cid := ids.Claim(target)
				containerByTarget[target] = cid
				m.Containers = append(m.Containers, Container{ID: cid, Title: target, Desc: "Deploy target (not declared under racks)", IsRack: true})
				m.Problems = append(m.Problems, fmt.Sprintf("gear %q deploys to undeclared target %q", g.Name, target))
				node.Parent = cid
			}
		} else {
			node.Parent = GlobalContainerID
			needGlobal = true
		}
		m.Gears[g.Name] = node
		m.Order = append(m.Order, g.Name)

		// An I/O gear bridges one socket. Whether its far side is external is
		// decided below, once every gear's address is known.
		if node.IsIO {
			ioGears = append(ioGears, g)
		}
	}

	m.resolveSockets(ioGears, ids)

	// Wires; unknown endpoints become placeholders under "unresolved".
	ensure := func(gearName string) {
		if _, ok := m.Gears[gearName]; ok {
			return
		}
		node := &GearNode{
			ID:      ids.Claim(gearName),
			Name:    gearName,
			Kind:    KindMissing,
			Parent:  MissingContainerID,
			Missing: true,
		}
		m.Gears[gearName] = node
		m.Order = append(m.Order, gearName)
		m.Problems = append(m.Problems, fmt.Sprintf("wire references undefined gear %q", gearName))
		needMissing = true
	}
	for i, w := range sc.Wires {
		fg, fp, okF := SplitPortRef(w.From)
		tg, tp, okT := SplitPortRef(w.To)
		if !okF || !okT {
			m.Problems = append(m.Problems, fmt.Sprintf("wire %d has a malformed endpoint (%q -> %q)", i, w.From, w.To))
			continue
		}
		ensure(fg)
		ensure(tg)
		edge := WireEdge{FromGear: fg, FromPort: fp, ToGear: tg, ToPort: tp, Raw: w.Raw, Loop: fg == tg, Tags: labelTags(w.Labels)}
		if edge.Loop {
			m.Gears[fg].Loops = append(m.Gears[fg].Loops, fp+" -> "+tp)
		}
		m.Wires = append(m.Wires, edge)
	}

	if needGlobal {
		m.Containers = append(m.Containers, Container{
			ID:    GlobalContainerID,
			Title: "Global gears",
			Desc:  "No deploy target: runs on every connected Rack",
		})
	}
	if needMissing {
		m.Containers = append(m.Containers, Container{
			ID:    MissingContainerID,
			Title: "Unresolved wire endpoints",
			Desc:  "Referenced by wires but not defined as gears",
		})
	}

	// Every deployment with Racks has a Mixer: each Rack connects outbound
	// to its embedded Snake, and cross-rack wires transit it.
	for _, c := range m.Containers {
		if c.IsRack {
			m.MixerID = ids.Claim("mixer")
			break
		}
	}
	// When the scenario names the region that hosts the Mixer, nest it inside
	// that zone instead of drawing it outside every region.
	if m.MixerID != "" && sc.Meta.MixerRegion != "" {
		if id, ok := zoneByTitle[ZoneLabelKey+": "+sc.Meta.MixerRegion]; ok {
			m.MixerZone = id
		} else {
			m.Problems = append(m.Problems, fmt.Sprintf("meta.mixer_region %q matches no rack region", sc.Meta.MixerRegion))
		}
	}
	return m
}

// labelTags renders labels as diagram tags: a marker label (value "" or
// "true") becomes just the key; otherwise key_value.
func labelTags(labels map[string]string) []string {
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	tags := make([]string, 0, len(keys))
	for _, k := range keys {
		switch v := labels[k]; v {
		case "", "true":
			tags = append(tags, SanitizeID(k))
		default:
			tags = append(tags, SanitizeID(k+"_"+v))
		}
	}
	return tags
}

// peerDesc says who stands in for a counterparty, when something does. A reader
// deciding whether a suite proves anything needs to know which participants are
// real and which are simulated, and that belongs on the box rather than in
// prose somewhere else.
func peerDesc(playedBy, how string) string {
	if playedBy == "" {
		return how
	}
	return "Played by " + playedBy + ". " + how + "."
}

// resolveSockets decides, for every I/O gear, whether the far side of its
// socket is another gear in this scenario or a genuine outsider.
//
// A client whose `connect` matches a server's `bind` is talking to that server,
// and drawing both as strangers hides the one relationship a reader is looking
// for. A server keeps its external box only when nothing here dials it, because
// something still must: the traffic has to come from somewhere.
func (m *Model) resolveSockets(ioGears []Gear, ids *IDSet) {
	servers := map[string]string{} // normalized bind address -> gear name
	for _, g := range ioGears {
		if mode, _ := g.Config["mode"].(string); mode == "server" {
			if addr := configAddr(g.Config, "bind", "listen"); addr != "" {
				servers[normalizeAddr(addr)] = g.Name
			}
		}
	}

	dialed := map[string]bool{}
	external := make([]Gear, 0, len(ioGears))
	for _, g := range ioGears {
		mode, _ := g.Config["mode"].(string)
		if mode == "client" {
			addr := configAddr(g.Config, "connect")
			if server, ok := servers[normalizeAddr(addr)]; ok && server != g.Name {
				m.Sockets = append(m.Sockets, SocketEdge{From: g.Name, To: server, Label: socketLabel(addr)})
				dialed[server] = true
				continue
			}
		}
		external = append(external, g)
	}

	for _, g := range external {
		if dialed[g.Name] {
			continue
		}
		if ext, ok := externalFor(g, ids); ok {
			m.Externals = append(m.Externals, ext)
		}
	}
}

// normalizeAddr makes ":8586" and "127.0.0.1:8586" the same address, since a
// server that binds every interface is reached on the loopback like any other.
func normalizeAddr(addr string) string {
	host, port, found := strings.Cut(addr, ":")
	if !found {
		return addr
	}
	switch host {
	case "", "0.0.0.0", "localhost", "[::]":
		host = "127.0.0.1"
	}
	return host + ":" + port
}

// externalFor derives the external socket endpoint of an I/O gear from its
// config (mode + bind/connect). Gears with no recognizable mode get none:
// the generator does not guess connection direction.
func externalFor(g Gear, ids *IDSet) (ExtNode, bool) {
	mode, _ := g.Config["mode"].(string)

	// A counterparty the scenario names is drawn by that name. "External
	// clients (:8586)" describes a socket; "Card scheme" describes who is on
	// the other end of it, and only the second is what a reader came for.
	peer := g.Labels["peer"]
	playedBy := g.Labels["peer_played_by"]

	switch mode {
	case "server":
		addr := configAddr(g.Config, "bind", "listen")
		title := "External clients"
		if addr != "" {
			title = "External clients (" + addr + ")"
		}
		desc := "Dial " + g.Name + " over one bidirectional socket each"
		if peer != "" {
			title, desc = peer, peerDesc(playedBy, "Dials "+g.Name+" and waits for the reply on the same socket")
		}
		return ExtNode{
			ID:      ids.Claim("ext_" + g.Name),
			Title:   title,
			Desc:    desc,
			Gear:    g.Name,
			Inbound: true,
			Label:   socketLabel(addr),
		}, true
	case "client":
		addr := configAddr(g.Config, "connect")
		title := "External endpoint"
		if addr != "" {
			title = "External endpoint (" + addr + ")"
		}
		desc := g.Name + " dials out over one bidirectional socket"
		if peer != "" {
			title, desc = peer, peerDesc(playedBy, g.Name+" dials it and reads the reply on the same socket")
		}
		return ExtNode{
			ID:      ids.Claim("ext_" + g.Name),
			Title:   title,
			Desc:    desc,
			Gear:    g.Name,
			Inbound: false,
			Label:   socketLabel(addr),
		}, true
	default:
		return ExtNode{}, false
	}
}

// configAddr returns the first non-empty string among the given config keys.
func configAddr(cfg map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := cfg[k].(string); ok && v != "" {
			return v
		}
	}
	return ""
}

func socketLabel(addr string) string {
	if addr == "" {
		return "socket"
	}
	return "socket " + addr
}

// docsBaseURL is the public documentation site; every gear element links to
// its gear reference page (or to the catalog overview for unknown types).
const docsBaseURL = "https://fluxrig.org/docs/reference/gears/"

// categoryToKind maps a manifest gear category to a LikeC4 element kind.
func categoryToKind(c sdk.GearCategory) string {
	switch c {
	case sdk.CategoryIO:
		return KindIO
	case sdk.CategoryCodec:
		return KindCodec
	default: // logic, observability, and anything new
		return KindLogic
	}
}

// kindForType classifies a gear type into an element kind by name prefix. It
// is the fallback for a gear type this build has no manifest for; known gears
// are classified from their manifest category instead.
func kindForType(gtype string) string {
	switch {
	case strings.HasPrefix(gtype, "io_"):
		return KindIO
	case strings.HasPrefix(gtype, "codec"):
		return KindCodec
	default:
		return KindLogic
	}
}

// SplitPortRef extracts (gear, port) from a wire endpoint. Endpoints are
// "gear.port" or "rack.gear.port" with dot-free segments, so the last
// two segments are always the gear and its port. The optional leading rack is
// not needed to locate a gear node here because gear names are globally unique
// in a scenario today; revisit when replicated racks reuse gear names.
func SplitPortRef(ref string) (gear, port string, ok bool) {
	parts := strings.Split(ref, ".")
	if len(parts) < 2 || len(parts) > 3 {
		return "", "", false
	}
	for _, p := range parts {
		if p == "" {
			return "", "", false
		}
	}
	return parts[len(parts)-2], parts[len(parts)-1], true
}

// IDSet hands out unique, valid LikeC4 identifiers for scenario names (which
// allow dashes; LikeC4 identifiers do not).
type IDSet struct{ used map[string]bool }

func NewIDSet() *IDSet { return &IDSet{used: make(map[string]bool)} }

func (s *IDSet) Claim(name string) string {
	id := SanitizeID(name)
	if !s.used[id] {
		s.used[id] = true
		return id
	}
	for i := 2; ; i++ {
		cand := fmt.Sprintf("%s_%d", id, i)
		if !s.used[cand] {
			s.used[cand] = true
			return cand
		}
	}
}

// SanitizeID maps an arbitrary scenario name to a LikeC4 identifier:
// [a-zA-Z_][a-zA-Z0-9_]*.
func SanitizeID(name string) string {
	var out strings.Builder
	for _, r := range name {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_':
			out.WriteRune(r)
		default:
			out.WriteByte('_')
		}
	}
	id := out.String()
	if id == "" {
		id = "unnamed"
	}
	if id[0] >= '0' && id[0] <= '9' {
		id = "n" + id
	}
	return id
}
