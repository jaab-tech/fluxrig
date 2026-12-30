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
// (e.g. labels: {region: east} puts the rack inside a "region: east" zone)
// when the scenario declares no meta.placement. A rack without it is drawn
// outside every zone.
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

// Zone is one container of the placement hierarchy. Path names it with every
// level above it ("site: north / hall: h1"), so two halls called h1 in two
// sites are two zones.
type Zone struct {
	ID     string
	Title  string // its own level only: "hall: h1"
	Path   string
	Parent string // enclosing zone id ("" at the outermost level)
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
	Inbound bool   // the external side opens the connection: a server gear's client
	Socket  bool   // the far side of an I/O gear's socket; false when only labels name it
	Label   string // relationship label (socket address)
	Zone    string // enclosing zone id, from the labels of its gear ("" for none)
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

// Build resolves racks/groups into containers (grouped into zones by their
// region label), places every gear, and normalizes wires, collecting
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
	levels, problems := placementLevels(sc.Meta)
	m.Problems = append(m.Problems, problems...)
	place := newPlacer(levels, sc.Racks)
	zoneByPath := make(map[string]string) // zone path -> zone id

	// claimZones creates the zones a Rack's path passes through and returns
	// the innermost. Only Racks create zones.
	claimZones := func(path []string) string {
		keys, titles := place.zoneKeys(path)
		parent := ""
		for i, key := range keys {
			id, ok := zoneByPath[key]
			if !ok {
				id = ids.Claim("zone_" + key)
				zoneByPath[key] = id
				m.Zones = append(m.Zones, Zone{ID: id, Title: titles[i], Path: key, Parent: parent})
			}
			parent = id
		}
		return parent
	}
	// zoneOf finds the zone of an external endpoint or the Mixer, which may
	// not create one: a value no Rack declares is a problem, not a new zone.
	zoneOf := func(who string, labels map[string]string) string {
		path, problem := place.resolve(who, labels)
		if problem != "" {
			m.Problems = append(m.Problems, problem)
			return ""
		}
		if path == nil {
			return ""
		}
		keys, _ := place.zoneKeys(path)
		inner := keys[len(keys)-1]
		if id, ok := zoneByPath[inner]; ok {
			return id
		}
		m.Problems = append(m.Problems, fmt.Sprintf("%s: %s matches no Rack, so it is drawn outside every zone", who, strings.ReplaceAll(inner, " / ", ", ")))
		return ""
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

		// The placement labels nest the rack into zones.
		path, problem := place.resolve(fmt.Sprintf("rack %q", title), r.Labels)
		if problem != "" {
			m.Problems = append(m.Problems, problem)
		} else if path != nil {
			c.Zone = claimZones(path)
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
			m.Problems = append(m.Problems, deprecatedLabels(g.Name, g.Labels)...)
		}
	}

	m.resolveSockets(ioGears, ids)
	m.labeledExternals(sc, ids)

	// The labels of a gear whose socket leaves the scenario describe the far
	// side: they place its external endpoint and are not tags of the gear.
	gearLabels := make(map[string]map[string]string, len(sc.Gears))
	for _, g := range sc.Gears {
		gearLabels[g.Name] = g.Labels
	}
	farKeys := map[string]bool{FarSideNameKey: true, FarSidePlayedByKey: true, deprecatedPeerKey: true, deprecatedPeerPlayedByKey: true}
	for _, k := range levels {
		farKeys[k] = true
	}
	for i := range m.Externals {
		e := &m.Externals[i]
		labels := gearLabels[e.Gear]
		e.Zone = zoneOf(fmt.Sprintf("the far side of gear %q", e.Gear), labels)
		own := make(map[string]string, len(labels))
		for k, v := range labels {
			if !farKeys[k] {
				own[k] = v
			}
		}
		m.Gears[e.Gear].Tags = labelTags(own)
	}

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
	// When the scenario places the Mixer, nest it inside that zone instead
	// of drawing it outside every zone. meta.mixer_region is the short form
	// for the outermost level.
	if m.MixerID != "" {
		labels, who := sc.Meta.Mixer.Labels, "meta.mixer"
		switch {
		case len(labels) > 0 && sc.Meta.MixerRegion != "":
			m.Problems = append(m.Problems, "meta.mixer and meta.mixer_region are both set, meta.mixer wins")
		case len(labels) == 0 && sc.Meta.MixerRegion != "":
			labels, who = map[string]string{levels[0]: sc.Meta.MixerRegion}, "meta.mixer_region"
		}
		if len(labels) > 0 {
			m.MixerZone = zoneOf(who, labels)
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
//
// Across Racks, a client dials the server's Rack by name: `rack-b:8583` reaches
// a server on rack-b that binds every interface on port 8583. A server that
// binds the loopback or another named host is not matched this way.
func (m *Model) resolveSockets(ioGears []Gear, ids *IDSet) {
	servers := map[string]string{}       // normalized bind address -> gear name
	serversByRack := map[string]string{} // "<rack>:<port>" -> gear name
	for _, g := range ioGears {
		if mode, _ := g.Config["mode"].(string); mode == "server" {
			if addr := configAddr(g.Config, "bind", "listen"); addr != "" {
				servers[normalizeAddr(addr)] = g.Name
				host, port, found := strings.Cut(addr, ":")
				if rack := g.DeployTarget(); found && rack != "" && wildcardHost(host) {
					serversByRack[rack+":"+port] = g.Name
				}
			}
		}
	}

	dialed := map[string]bool{}
	external := make([]Gear, 0, len(ioGears))
	for _, g := range ioGears {
		mode, _ := g.Config["mode"].(string)
		if mode == "client" {
			addr := configAddr(g.Config, "connect")
			server, ok := servers[normalizeAddr(addr)]
			if !ok {
				server, ok = serversByRack[addr]
			}
			if ok && server != g.Name {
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

// wildcardHost reports whether a bind host listens on every interface, so that
// another host can reach it.
func wildcardHost(host string) bool {
	switch host {
	case "", "0.0.0.0", "[::]":
		return true
	}
	return false
}

// externalFor derives the external socket endpoint of an I/O gear from its
// config (mode + bind/connect). Gears with no recognizable mode get none:
// the generator does not guess connection direction.
func externalFor(g Gear, ids *IDSet) (ExtNode, bool) {
	mode, _ := g.Config["mode"].(string)

	// A counterparty the scenario names is drawn by that name. "External
	// clients (:8586)" describes a socket; "Card scheme" describes who is on
	// the other end of it, and only the second is what a reader came for.
	peer, playedBy := farSide(g.Labels)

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
			Socket:  true,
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
			Socket:  true,
			Label:   socketLabel(addr),
		}, true
	default:
		return ExtNode{}, false
	}
}

// labeledExternals draws the far side a gear that is not an I/O gear names in
// its labels: the public API a source reads, or the service a sink writes to.
// The scenario knows no address for it, so only the labels can name it. The
// arrow runs from the gear to its far side, the way a socket runs from the
// client to the server: the gear opens the connection, to read from it or to
// write to it. Whether the gear reads or writes comes from its wires: a source
// has wires out and none in, a sink wires in and none out. Any other gear with
// a far side is reported: what it does there would be a guess.
func (m *Model) labeledExternals(sc *Scenario, ids *IDSet) {
	in, out := map[string]int{}, map[string]int{}
	for _, w := range sc.Wires {
		fg, _, okF := SplitPortRef(w.From)
		tg, _, okT := SplitPortRef(w.To)
		if !okF || !okT || fg == tg {
			continue
		}
		out[fg]++
		in[tg]++
	}
	for _, g := range sc.Gears {
		node, ok := m.Gears[g.Name]
		if !ok || node.IsIO {
			continue
		}
		peer, playedBy := farSide(g.Labels)
		if peer == "" {
			continue
		}
		var how, label string
		switch {
		case out[g.Name] > 0 && in[g.Name] == 0:
			how, label = g.Name+" reads it", "read by "+g.Name
		case in[g.Name] > 0 && out[g.Name] == 0:
			how, label = g.Name+" writes to it", "written by "+g.Name
		default:
			m.Problems = append(m.Problems, fmt.Sprintf(
				"gear %q names a far side but is neither a source nor a sink: it is not drawn", g.Name))
			continue
		}
		m.Externals = append(m.Externals, ExtNode{
			ID:    ids.Claim("ext_" + g.Name),
			Title: peer,
			Desc:  peerDesc(playedBy, how),
			Gear:  g.Name,
			Label: label,
		})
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
