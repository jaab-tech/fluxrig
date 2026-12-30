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
		case "bus":
			buses++
			require.Equal(t, "mixer", c.Destination.Node)
			require.Empty(t, r.Protocol, "the bus is not a CALM protocol")
		case "socket":
			sockets++
			require.Equal(t, "TCP", r.Protocol)
		}
	}
	require.Equal(t, 5, wires, "the six wires, less the one a gear has to itself")
	require.Equal(t, 2, buses, "each Rack connects to the Mixer")
	require.Equal(t, 1, sockets, "the I/O server has one socket to the outside")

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
	for _, r := range a.Relationships {
		require.False(t, seen[r.UniqueID], "duplicate unique-id %q", r.UniqueID)
		seen[r.UniqueID] = true
		switch {
		case r.Type.Connects != nil:
			require.True(t, nodes[r.Type.Connects.Source.Node], "%s: no node %q", r.UniqueID, r.Type.Connects.Source.Node)
			require.True(t, nodes[r.Type.Connects.Destination.Node], "%s: no node %q", r.UniqueID, r.Type.Connects.Destination.Node)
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

// ---- validation against the CALM 1.3 schemas ----

// calmSchema loads the vendored CALM 1.3 schemas. They are written for JSON
// Schema 2020-12 and use only references and keywords that draft-07 has too, so
// they are read as draft-07 by the validator the engine already has.
func calmSchema(t *testing.T) *gojsonschema.Schema {
	t.Helper()
	dir := filepath.Join("testdata", "calm-1.3")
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

// The generated document validates against the CALM 1.3 schema, for the fixture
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

// A far side that only labels name is an actor with a relationship that claims
// no protocol: the scenario knows none for it. The schema still accepts it.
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
		require.Empty(t, r.Protocol)
		require.Equal(t, "read by feed", r.Description)
		require.Equal(t, "feed", r.Type.Connects.Source.Node, "the gear connects to the API it reads")
		require.Equal(t, "external-feed", r.Type.Connects.Destination.Node)
	}
	require.True(t, found, "the API is drawn")
}
