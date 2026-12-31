// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package calm

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/xeipuuv/gojsonschema"

	"github.com/jaab-tech/fluxrig/pkg/gears"
	"github.com/jaab-tech/fluxrig/pkg/sdk"
	"github.com/jaab-tech/fluxrig/pkg/viz/topology"
)

func manifests(gearType string) (sdk.Manifest, bool) {
	return gears.NewFactory().Manifest(gearType)
}

// twoRegions has two zones, a Rack in each, gears deployed to them, a gear with
// no deploy target, an I/O server that something outside dials, a wire to a gear
// that nothing defines, a gear wired to itself, and a Mixer in the east.
const twoRegions = `
meta:
  name: Two Region Switch
  version: 1.0.0
  mixer_region: east
racks:
  - name: rack-east
    labels: { region: east, role: switch }
  - name: rack-west
    labels: { region: west }
gears:
  - name: terminals-east
    type: io_iso8583
    deploy: rack-east
    config: { mode: server, bind: ":8583" }
    labels: { name: Terminals }
  - name: decode-east
    type: codec_iso8583
    deploy: rack-east
  - name: switch-east
    type: bento
    deploy: rack-east
    doc: "Routing logic"
  - name: switch-west
    type: bento
    deploy: rack-west
  - name: audit
    type: bento
  - name: rack-east
    type: bento
    deploy: rack-west
wires:
  - from: terminals-east.out
    to: decode-east.in
  - from: decode-east.out
    to: switch-east.in
  - from: switch-east.remote
    to: switch-west.in
  - from: switch-east.tap
    to: audit.in
  - from: switch-east.out
    to: ghost.in
  - from: audit.out
    to: audit.in
`

func generate(t *testing.T, y string) (*Architecture, []string) {
	t.Helper()
	sc, notes, err := topology.ParseScenario([]byte(y))
	require.NoError(t, err)
	require.Empty(t, notes)
	a, problems, err := Generate(sc, manifests)
	require.NoError(t, err)
	return a, problems
}

func node(t *testing.T, a *Architecture, id string) Node {
	t.Helper()
	for _, n := range a.Nodes {
		if n.UniqueID == id {
			return n
		}
	}
	t.Fatalf("no node %q in %v", id, nodeIDs(a))
	return Node{}
}

func nodeIDs(a *Architecture) []string {
	ids := make([]string, 0, len(a.Nodes))
	for _, n := range a.Nodes {
		ids = append(ids, n.UniqueID)
	}
	return ids
}

// iface returns one interface of a node.
func iface(t *testing.T, a *Architecture, nodeID, id string) Interface {
	t.Helper()
	for _, i := range node(t, a, nodeID).Interfaces {
		if i.UniqueID == id {
			return i
		}
	}
	t.Fatalf("node %q has no interface %q", nodeID, id)
	return Interface{}
}

func fluxrigOf(n Node) map[string]any {
	m, _ := n.Metadata[MetadataKey].(map[string]any)
	return m
}

func kindOf(n Node) string {
	s, _ := fluxrigOf(n)["kind"].(string)
	return s
}

// relationships of one variant that name container as the one holding nodes.
func holders(a *Architecture, deployed bool) map[string][]string {
	out := map[string][]string{}
	for _, r := range a.Relationships {
		c := r.Type.ComposedOf
		if deployed {
			c = r.Type.DeployedIn
		}
		if c != nil {
			out[c.Container] = append(out[c.Container], c.Nodes...)
		}
	}
	return out
}

// The node types are the standard ones, and what is fluxrig's is in metadata.
func TestNodeTypesAreStandardAndFluxrigIsInMetadata(t *testing.T) {
	a, _ := generate(t, twoRegions)

	require.Equal(t, "system", node(t, a, "mixer").NodeType)
	require.Equal(t, KindMixer, kindOf(node(t, a, "mixer")))
	require.Equal(t, "network", node(t, a, "zone-region-east").NodeType)
	require.Equal(t, "system", node(t, a, "rack-east").NodeType)
	require.Equal(t, KindRack, kindOf(node(t, a, "rack-east")))
	require.Equal(t, "service", node(t, a, "switch-east").NodeType)
	require.Equal(t, KindGear, kindOf(node(t, a, "switch-east")))

	sw := fluxrigOf(node(t, a, "switch-east"))
	require.Equal(t, "bento", sw["gear_type"])
	require.Equal(t, "rack-east", sw["rack"], "a gear names the Rack it runs on")
	require.Equal(t, "logic", sw["category"])
	require.Equal(t, "io", fluxrigOf(node(t, a, "terminals-east"))["category"])
	require.Equal(t, "codec", fluxrigOf(node(t, a, "decode-east"))["category"])

	// A Rack is found by the name it answers to.
	rack := fluxrigOf(node(t, a, "rack-east"))
	require.Equal(t, "rack-east", rack["rack"])
	require.Equal(t, map[string]string{"region": "east", "role": "switch"}, rack["labels"])
	require.Equal(t, "Rack: switch", node(t, a, "rack-east").Description)

	require.Equal(t, "actor", node(t, a, "external-terminals-east").NodeType)
	require.Equal(t, "Terminals", node(t, a, "external-terminals-east").Name)
}

// A gear runs in its Rack (deployed-in), a zone holds its Racks (composed-of),
// and a gear with no deploy target is in a container of its own.
func TestContainment(t *testing.T) {
	a, _ := generate(t, twoRegions)

	deployed := holders(a, true)
	require.ElementsMatch(t, []string{"terminals-east", "decode-east", "switch-east"}, deployed["rack-east"])
	require.ElementsMatch(t, []string{"switch-west", "rack-east-2"}, deployed["rack-west"],
		"a gear named as a Rack gets another id, and keeps its name")

	composed := holders(a, false)
	require.ElementsMatch(t, []string{"rack-east", "mixer"}, composed["zone-region-east"], "the Mixer sits in the zone the scenario names")
	require.ElementsMatch(t, []string{"rack-west"}, composed["zone-region-west"])
	require.Equal(t, []string{"audit"}, composed["global-gears"])
	require.Equal(t, []string{"ghost"}, composed["unresolved-endpoints"])

	gear := node(t, a, "rack-east-2")
	require.Equal(t, "rack-east", gear.Name)
	require.Equal(t, "rack-west", fluxrigOf(gear)["rack"])
}

func TestWiresSocketsAndTheBus(t *testing.T) {
	a, problems := generate(t, twoRegions)

	var wires, buses, sockets int
	for _, r := range a.Relationships {
		c := r.Type.Connects
		if c == nil {
			continue
		}
		switch r.Metadata[MetadataKey].(map[string]any)["kind"] {
		case "wire":
			wires++
			require.NotEmpty(t, r.Description)
			require.Len(t, c.Source.Interfaces, 1, "%s: a wire leaves one port", r.UniqueID)
			require.Len(t, c.Destination.Interfaces, 1, "%s: a wire enters one port", r.UniqueID)
		case "bus":
			buses++
			require.Equal(t, "mixer", c.Destination.Node)
			require.Equal(t, []string{"mixer-bus"}, c.Destination.Interfaces)
			require.Empty(t, c.Source.Interfaces, "the Rack's end of the bus has no interface of its own")
		case "socket":
			sockets++
			require.Equal(t, "terminals-east", c.Destination.Node, "the outside dials the server")
			require.Equal(t, []string{"terminals-east-socket"}, c.Destination.Interfaces)
			require.Empty(t, c.Source.Interfaces, "the far side has no interface")
		}
	}
	require.Equal(t, 5, wires, "the six wires, less the one a gear has to itself")
	require.Equal(t, 2, buses, "each Rack connects to the Mixer")
	require.Equal(t, 1, sockets, "the I/O server has one socket to the outside")

	bus := iface(t, a, "mixer", "mixer-bus")
	require.Equal(t, Interface{UniqueID: "mixer-bus", Type: InterfaceBus, Role: "server", Protocol: "NATS"}, bus)

	self := fluxrigOf(node(t, a, "audit"))["self_wires"]
	require.Equal(t, []string{"out -> in"}, self, "a self-wire is a note on the gear")

	require.NotEmpty(t, problems)
	require.Contains(t, problems[0], "ghost")
	require.Equal(t, KindMissing, kindOf(node(t, a, "ghost")))
}

// Every id is unique, and every relationship names nodes that exist.
func TestTheDocumentIsConsistent(t *testing.T) {
	a, _ := generate(t, twoRegions)

	seen := map[string]bool{}
	nodes := map[string]bool{}
	for _, n := range a.Nodes {
		require.False(t, seen[n.UniqueID], "duplicate unique-id %q", n.UniqueID)
		seen[n.UniqueID], nodes[n.UniqueID] = true, true
		require.NotEmpty(t, n.Name)
		require.NotEmpty(t, n.Description)
		require.NotEmpty(t, n.NodeType)
	}
	// node unique-id -> the unique-ids of its interfaces
	ifaces := map[string]map[string]bool{}
	for _, n := range a.Nodes {
		ifaces[n.UniqueID] = map[string]bool{}
		for _, i := range n.Interfaces {
			require.False(t, seen[i.UniqueID], "duplicate unique-id %q", i.UniqueID)
			seen[i.UniqueID] = true
			ifaces[n.UniqueID][i.UniqueID] = true
			require.NotEmpty(t, i.Type)
		}
	}
	end := func(rel string, ref NodeRef) {
		require.True(t, nodes[ref.Node], "%s: no node %q", rel, ref.Node)
		for _, i := range ref.Interfaces {
			require.True(t, ifaces[ref.Node][i], "%s: node %q has no interface %q", rel, ref.Node, i)
		}
	}
	for _, r := range a.Relationships {
		require.False(t, seen[r.UniqueID], "duplicate unique-id %q", r.UniqueID)
		seen[r.UniqueID] = true
		switch {
		case r.Type.Connects != nil:
			end(r.UniqueID, r.Type.Connects.Source)
			end(r.UniqueID, r.Type.Connects.Destination)
		case r.Type.DeployedIn != nil || r.Type.ComposedOf != nil:
			c := r.Type.DeployedIn
			if c == nil {
				c = r.Type.ComposedOf
			}
			require.True(t, nodes[c.Container], "%s: no container %q", r.UniqueID, c.Container)
			for _, n := range c.Nodes {
				require.True(t, nodes[n], "%s: no node %q", r.UniqueID, n)
			}
		default:
			t.Fatalf("%s has no relationship type", r.UniqueID)
		}
	}
}

// The same scenario gives the same bytes: a document that moves is a diff that
// means nothing.
func TestOutputIsDeterministic(t *testing.T) {
	var first []byte
	for i := 0; i < 5; i++ {
		a, _ := generate(t, twoRegions)
		out, err := Marshal(a)
		require.NoError(t, err)
		if first == nil {
			first = out
			continue
		}
		require.Equal(t, string(first), string(out))
	}
	require.Equal(t, byte('\n'), first[len(first)-1])
}

func TestNilScenarioIsRefused(t *testing.T) {
	_, _, err := Generate(nil, nil)
	require.Error(t, err)
}

// A scenario with no Racks has no Mixer to draw, and gears with no deploy target
// are the global ones.
func TestAScenarioWithNoRacksHasNoMixer(t *testing.T) {
	a, _ := generate(t, `
meta: { name: solo, version: 1.0.0 }
gears:
  - name: only
    type: bento
`)
	for _, n := range a.Nodes {
		require.NotEqual(t, KindMixer, kindOf(n))
	}
	require.Equal(t, []string{"only"}, holders(a, false)["global-gears"])
	for _, r := range a.Relationships {
		if r.Type.Connects != nil {
			require.NotEqual(t, "bus", r.Metadata[MetadataKey].(map[string]any)["kind"])
		}
	}
}

// ---- validation against the CALM 1.4 schemas ----

// calmSchema loads the vendored CALM 1.4 schemas. They are written for JSON
// Schema 2020-12 and use only references and keywords that draft-07 has too, so
// they are read as draft-07 by the validator the engine already has.
func calmSchema(t *testing.T) *gojsonschema.Schema {
	t.Helper()
	dir := filepath.Join("testdata", "calm-1.4")
	sl := gojsonschema.NewSchemaLoader()
	sl.Draft = gojsonschema.Draft7
	sl.AutoDetect = false
	for _, name := range []string{"interface", "control", "flow", "units", "control-requirement", "evidence"} {
		raw, err := os.ReadFile(filepath.Join(dir, name+".json"))
		require.NoError(t, err)
		require.NoError(t, sl.AddSchemas(gojsonschema.NewBytesLoader(raw)), name)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "core.json"))
	require.NoError(t, err)
	schema, err := sl.Compile(gojsonschema.NewBytesLoader(raw))
	require.NoError(t, err)
	return schema
}

func validate(t *testing.T, schema *gojsonschema.Schema, a *Architecture) {
	t.Helper()
	out, err := Marshal(a)
	require.NoError(t, err)
	res, err := schema.Validate(gojsonschema.NewBytesLoader(out))
	require.NoError(t, err)
	if !res.Valid() {
		for _, e := range res.Errors() {
			t.Errorf("not valid CALM: %s", e)
		}
	}
	// And it is JSON a CALM tool can read back.
	var back Architecture
	require.NoError(t, json.Unmarshal(out, &back))
	require.Equal(t, a.Name, back.Name)
}

// The generated document validates against the CALM 1.4 schema, for the fixture
// and for every scenario the repository ships.
func TestGeneratedDocumentsAreValidCALM(t *testing.T) {
	schema := calmSchema(t)
	a, _ := generate(t, twoRegions)
	validate(t, schema, a)

	var files []string
	for _, pattern := range []string{
		"../../../examples/scenarios/*.yaml",
		"../../../test/robot/suites/*/scenarios/*.yaml",
	} {
		m, err := filepath.Glob(pattern)
		require.NoError(t, err)
		files = append(files, m...)
	}
	require.NotEmpty(t, files, "the scenarios of the repository were not found")
	for _, f := range files {
		t.Run(filepath.ToSlash(f), func(t *testing.T) {
			content, err := os.ReadFile(f)
			require.NoError(t, err)
			sc, _, err := topology.ParseScenario(content)
			require.NoError(t, err)
			arch, _, err := Generate(sc, manifests)
			require.NoError(t, err)
			validate(t, schema, arch)
		})
	}
}

// A scenario that declares its levels nests zones in zones, and the far side of
// a socket goes in the zone its gear's labels name.
func TestNestedPlacement(t *testing.T) {
	a, problems := generate(t, `
meta:
  name: sites
  version: 1.0.0
  placement: [site, hall]
  mixer: {labels: {site: north}}
racks:
  - {name: r1, labels: {site: north, hall: h1}}
  - {name: r2, labels: {hall: h1}}
gears:
  - name: scheme
    type: io_iso8583
    deploy: r1
    config: {mode: client, connect: "scheme.example:8583"}
    labels: {name: Card scheme, hall: h1}
`)
	require.Empty(t, problems)
	site := node(t, a, "zone-site-north")
	hall := node(t, a, "zone-site-north-hall-h1")
	require.Equal(t, "site: north", site.Name)
	require.Equal(t, "hall: h1", hall.Name)

	held := holders(a, false)
	require.ElementsMatch(t, []string{"zone-site-north-hall-h1", "mixer"}, held["zone-site-north"])
	require.ElementsMatch(t, []string{"r1", "r2", "external-scheme"}, held["zone-site-north-hall-h1"])
	validate(t, calmSchema(t), a)
}

// The schema is not a rubber stamp: a document with a node that lacks a
// description does not validate.
func TestTheSchemaRefusesABrokenDocument(t *testing.T) {
	schema := calmSchema(t)
	out, err := json.Marshal(map[string]any{"nodes": []map[string]any{{"unique-id": "x", "node-type": "service", "name": "x"}}})
	require.NoError(t, err)
	res, err := schema.Validate(gojsonschema.NewBytesLoader(out))
	require.NoError(t, err)
	require.False(t, res.Valid(), "a node with no description must not validate")
}

// A far side that only labels name is an actor with a relationship that names
// no interface: the scenario knows no protocol for it. The schema still accepts
// it.
func TestAFarSideNamedByLabelsIsNotASocket(t *testing.T) {
	a, _ := generate(t, `
meta: {name: Public Feed, version: 1.0.0}
racks:
  - name: rack-a
gears:
  - name: feed
    type: bento
    deploy: rack-a
    labels: {name: Public API, played_by: mempool.space}
  - name: log
    type: log
    deploy: rack-a
wires:
  - {from: feed.out, to: log.in}
`)
	var found bool
	for _, r := range a.Relationships {
		meta, _ := r.Metadata[MetadataKey].(map[string]any)
		if meta["kind"] != "far_side" {
			continue
		}
		found = true
		require.Empty(t, r.Type.Connects.Source.Interfaces, "no interface: the scenario knows no protocol for it")
		require.Empty(t, r.Type.Connects.Destination.Interfaces)
		require.Equal(t, "read by feed", r.Description)
		require.Equal(t, "feed", r.Type.Connects.Source.Node, "the gear connects to the API it reads")
		require.Equal(t, "external-feed", r.Type.Connects.Destination.Node)
	}
	require.True(t, found, "the API is drawn")
}

// The document is written for CALM 1.4.
func TestTheDocumentNamesCALM14(t *testing.T) {
	a, _ := generate(t, twoRegions)
	require.Equal(t, "https://calm.finos.org/release/1.4/meta/calm.json", a.Schema)
}

// A gear has one interface for each port a wire names, in the order the wires
// name them, with the direction the wires use it in.
func TestAGearHasAnInterfaceForEachWiredPort(t *testing.T) {
	a, _ := generate(t, twoRegions)

	require.Equal(t, []Interface{
		{UniqueID: "switch-east-in", Type: InterfacePort, Name: "in", Direction: "in"},
		{UniqueID: "switch-east-remote", Type: InterfacePort, Name: "remote", Direction: "out"},
		{UniqueID: "switch-east-tap", Type: InterfacePort, Name: "tap", Direction: "out"},
		{UniqueID: "switch-east-out", Type: InterfacePort, Name: "out", Direction: "out"},
	}, node(t, a, "switch-east").Interfaces)

	// A wire names the two ports it joins.
	for _, r := range a.Relationships {
		if r.UniqueID != "wire-switch-east-switch-west" {
			continue
		}
		require.Equal(t, NodeRef{Node: "switch-east", Interfaces: []string{"switch-east-remote"}}, r.Type.Connects.Source)
		require.Equal(t, NodeRef{Node: "switch-west", Interfaces: []string{"switch-west-in"}}, r.Type.Connects.Destination)
	}

	// A gear that no wire names has no interface, and a gear that nothing
	// defines has the port the wire names on it.
	require.Empty(t, node(t, a, "rack-east-2").Interfaces)
	require.Equal(t, "in", iface(t, a, "ghost", "ghost-in").Name)
}

// A port that wires use in both directions is one interface.
func TestAPortUsedBothWaysIsInOut(t *testing.T) {
	a, _ := generate(t, `
meta: {name: Both Ways, version: 1.0.0}
gears:
  - {name: a, type: bento}
  - {name: b, type: bento}
wires:
  - {from: a.io, to: b.in}
  - {from: b.out, to: a.io}
`)
	require.Equal(t, []Interface{
		{UniqueID: "a-io", Type: InterfacePort, Name: "io", Direction: "inout"},
	}, node(t, a, "a").Interfaces)
}

// The socket of an I/O gear is an interface with the role, the protocol and the
// address of its configuration. A socket between two gears of the scenario
// joins the client's interface to the server's.
func TestTheSocketOfAnIOGearIsAnInterface(t *testing.T) {
	a, _ := generate(t, `
meta: {name: Sockets, version: 1.0.0}
racks:
  - name: rack-a
  - name: rack-b
gears:
  - name: acquirer
    type: io_iso8583
    deploy: rack-a
    config: {mode: client, connect: "rack-b:8583"}
  - name: issuer
    type: io_iso8583
    deploy: rack-b
    config: {mode: server, bind: "0.0.0.0:8583"}
  - name: secure
    type: io_iso8583
    deploy: rack-a
    config: {mode: server, bind: ":9443", tls: {enabled: true}}
  - name: mutual
    type: io_iso8583
    deploy: rack-a
    config: {mode: client, connect: "scheme.example.com:9444", tls: {enabled: true, client_auth: true}}
  - name: templated
    type: io_tcp
    deploy: rack-a
    config: {mode: client, connect: "${SCHEME_ADDR}"}
  - name: undirected
    type: io_tcp
    deploy: rack-a
`)
	require.Equal(t, Interface{
		UniqueID: "acquirer-socket", Type: InterfaceSocket, Role: "client", Protocol: "TCP", Host: "rack-b", Port: 8583,
	}, iface(t, a, "acquirer", "acquirer-socket"))
	require.Equal(t, Interface{
		UniqueID: "issuer-socket", Type: InterfaceSocket, Role: "server", Protocol: "TCP", Port: 8583,
	}, iface(t, a, "issuer", "issuer-socket"), "a server that binds every address names no host")
	require.Equal(t, "TLS", iface(t, a, "secure", "secure-socket").Protocol)
	require.Equal(t, "mTLS", iface(t, a, "mutual", "mutual-socket").Protocol)
	require.Equal(t, Interface{
		UniqueID: "templated-socket", Type: InterfaceSocket, Role: "client", Protocol: "TCP", Address: "${SCHEME_ADDR}",
	}, iface(t, a, "templated", "templated-socket"), "an address that is not host:port is kept as written")
	require.Empty(t, node(t, a, "undirected").Interfaces, "no mode, no socket: the direction would be a guess")

	var joined bool
	for _, r := range a.Relationships {
		if r.UniqueID != "socket-acquirer-issuer" {
			continue
		}
		joined = true
		require.Equal(t, NodeRef{Node: "acquirer", Interfaces: []string{"acquirer-socket"}}, r.Type.Connects.Source)
		require.Equal(t, NodeRef{Node: "issuer", Interfaces: []string{"issuer-socket"}}, r.Type.Connects.Destination)
	}
	require.True(t, joined, "the client and the server of the scenario share one relationship")

	validate(t, calmSchema(t), a)
}

// CALM 1.4 has no protocol on a relationship: the protocol is on an interface.
func TestNoRelationshipCarriesAProtocol(t *testing.T) {
	a, _ := generate(t, twoRegions)
	out, err := Marshal(a)
	require.NoError(t, err)
	var doc struct {
		Relationships []map[string]any `json:"relationships"`
	}
	require.NoError(t, json.Unmarshal(out, &doc))
	require.NotEmpty(t, doc.Relationships)
	for _, r := range doc.Relationships {
		require.NotContains(t, r, "protocol", "%v", r["unique-id"])
	}
}

// The controls go on the node of the Mixer and nowhere else, and the document
// is still valid CALM.
func TestControlsAreOnTheMixer(t *testing.T) {
	sc, _, err := topology.ParseScenario([]byte(oneSocket))
	require.NoError(t, err)
	a, _, err := Generate(sc, manifests, WithMixerControls(map[string]Control{"ccc-x-cn01": {
		Description: "A control.",
		Requirements: []ControlDetail{{RequirementURL: CCCControlURL, Config: ControlConfig{
			ControlID: "CCC.X.CN01", Name: "n", Description: "d", URL: "https://example.com", Responsibility: "fluxrig",
		}}},
	}}))
	require.NoError(t, err)
	validate(t, calmSchema(t), a)
	require.NotEmpty(t, a.MixerID())
	for _, n := range a.Nodes {
		require.Equal(t, n.UniqueID == a.MixerID(), len(n.Controls) > 0, n.UniqueID)
	}
}
