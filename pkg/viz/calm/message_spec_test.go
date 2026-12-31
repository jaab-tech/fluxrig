// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package calm

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"os"

	"github.com/stretchr/testify/require"
	"github.com/xeipuuv/gojsonschema"

	"github.com/jaab-tech/fluxrig/pkg/viz/topology"
)

const oneSocket = `
meta: { name: One Socket, version: 1.0.0 }
racks: [{ name: r }]
gears:
  - name: terminals
    type: io_iso8583
    deploy: r
    config: { mode: server, bind: ":8583", tls: { enabled: true } }
  - name: decode
    type: codec_iso8583
    deploy: r
    config: { spec_path: "net:v1.2.0", direction: decode }
  - name: encode
    type: codec_iso8583
    deploy: r
    config: { spec_path: "net:v1.2.0", direction: encode }
  - name: raw
    type: io_tcp
    deploy: r
    config: { mode: server, bind: ":9000" }
wires:
  - { from: terminals.out, to: decode.in }
  - { from: encode.out, to: terminals.in }
  - { from: raw.out, to: encode.in }
`

const specDoc = "spec:\n  id: net\n  version: 1.2.0\n"

func generateWith(t *testing.T, y, base string) *Architecture {
	t.Helper()
	sc, _, err := topology.ParseScenario([]byte(y))
	require.NoError(t, err)
	a, _, err := Generate(sc, manifests, WithSpecs(func(ref string) (MessageSpec, bool) {
		if strings.HasPrefix(ref, "gone") {
			return MessageSpec{}, false
		}
		return DescribeSpec([]byte(specDoc), SpecAddress(base, ref))
	}))
	require.NoError(t, err)
	return a
}

// definition compiles one of the published interface definitions.
func definition(t *testing.T, name string) *gojsonschema.Schema {
	t.Helper()
	sl := gojsonschema.NewSchemaLoader()
	sl.Draft, sl.AutoDetect = gojsonschema.Draft7, false
	spec, err := Definitions.ReadFile("definitions/message-specification.json")
	require.NoError(t, err)
	if name != "message-specification" {
		require.NoError(t, sl.AddSchemas(gojsonschema.NewBytesLoader(spec)))
	}
	raw, err := Definitions.ReadFile("definitions/" + name + ".json")
	require.NoError(t, err)
	s, err := sl.Compile(gojsonschema.NewBytesLoader(raw))
	require.NoError(t, err)
	return s
}

func requireValid(t *testing.T, s *gojsonschema.Schema, v any) {
	t.Helper()
	raw, err := json.Marshal(v)
	require.NoError(t, err)
	res, err := s.Validate(gojsonschema.NewBytesLoader(raw))
	require.NoError(t, err)
	require.Empty(t, res.Errors(), string(raw))
}

// The site serves each definition at the URL of its $id, and the examples in
// each follow it.
func TestTheDefinitionsNameTheirURLAndTheirExamplesHold(t *testing.T) {
	for _, name := range []string{"iso8583-tcp", "message-specification"} {
		raw, err := Definitions.ReadFile("definitions/" + name + ".json")
		require.NoError(t, err)
		var doc struct {
			ID       string `json:"$id"`
			Examples []any  `json:"examples"`
		}
		require.NoError(t, json.Unmarshal(raw, &doc))
		require.Equal(t, DefinitionBase+name+".json", doc.ID)
		require.NotEmpty(t, doc.Examples)
		for _, e := range doc.Examples {
			requireValid(t, definition(t, name), e)
		}
	}
	require.Equal(t, DefinitionBase+"iso8583-tcp.json", ISO8583TCPURL)
}

// With an address for the spec, the socket follows the published definition
// and keeps the open properties, TLS among them.
func TestASocketNamesItsMessageSpecification(t *testing.T) {
	a := generateWith(t, oneSocket, "https://mixer.example.com/api/v1/specs")
	s := iface(t, a, "terminals", "terminals-socket")
	require.Equal(t, protocolTLS, s.Protocol)
	require.NotNil(t, s.MessageSpec)
	require.Equal(t, "1.2.0", s.MessageSpec.Version)
	require.Equal(t, "https://mixer.example.com/api/v1/specs/net/v1.2.0", s.MessageSpec.URL)
	require.Len(t, s.MessageSpec.SHA256, 64)
	require.Equal(t, ISO8583TCPURL, s.DefinitionURL)
	requireValid(t, definition(t, "iso8583-tcp"), s.Config)
	require.Equal(t, &Framing{LengthPrefix: LengthPrefix{Bytes: 2, Encoding: "binary"}}, s.Config.Protocol.Framing)

	require.Nil(t, iface(t, a, "raw", "raw-socket").MessageSpec, "a raw TCP gear claims no ISO 8583")
	validate(t, calmSchema(t), a)
}

// With no address, the version and the digest are there and the full form,
// which needs a URL, is not.
func TestASpecWithNoAddressKeepsItsVersionAndDigest(t *testing.T) {
	a := generateWith(t, oneSocket, "")
	s := iface(t, a, "terminals", "terminals-socket")
	require.NotNil(t, s.MessageSpec)
	require.Empty(t, s.MessageSpec.URL)
	require.Empty(t, s.DefinitionURL)
	require.Nil(t, s.Config)
	validate(t, calmSchema(t), a)
}

func TestTheDocumentDoesNotGuessASpecification(t *testing.T) {
	const base = "https://specs.example.com"
	for name, c := range map[string]struct{ old, new string }{
		"two codecs, two specs": {`{ spec_path: "net:v1.2.0", direction: encode }`, `{ spec_path: "other:v1.0.0", direction: encode }`},
		"unreadable":            {`net:v1.2.0`, `gone:v1`},
		"no codec":              {`type: codec_iso8583`, `type: bento`},
	} {
		y := strings.ReplaceAll(oneSocket, c.old, c.new)
		require.NotEqual(t, oneSocket, y, name)
		s := iface(t, generateWith(t, y, base), "terminals", "terminals-socket")
		require.Nil(t, s.MessageSpec, name)
		require.Nil(t, s.Config, name)
	}
	// An address that still holds a placeholder has no port to state.
	y := strings.Replace(oneSocket, `":8583"`, `"${BIND}"`, 1)
	s := iface(t, generateWith(t, y, base), "terminals", "terminals-socket")
	require.NotNil(t, s.MessageSpec)
	require.Nil(t, s.Config)
	// A caller that reads no specs gets the document as it was.
	a, _ := generate(t, oneSocket)
	require.Nil(t, iface(t, a, "terminals", "terminals-socket").MessageSpec)
}

func TestFraming(t *testing.T) {
	prefix := func(n int, incl bool) LengthPrefix {
		return LengthPrefix{Bytes: n, Encoding: "binary", IncludesPrefix: incl}
	}
	for name, c := range map[string]struct {
		cfg  map[string]any
		want *Framing
	}{
		"defaults":      {map[string]any{}, &Framing{LengthPrefix: prefix(2, false)}},
		"four, counted": {map[string]any{"frame_length_size": 4, "frame_includes_header": true}, &Framing{LengthPrefix: prefix(4, true)}},
		"header":        {map[string]any{"protocol_header_size": 12}, &Framing{LengthPrefix: prefix(2, false), HeaderBytes: 12}},
		"TPDU, which the gear reads in place of the header": {map[string]any{"protocol_header_size": 12, "tpdu_enabled": true}, &Framing{LengthPrefix: prefix(2, false), HeaderBytes: 5}},
		"ASCII digits, four by default":                     {map[string]any{"frame_length_encoding": "ascii_decimal"}, &Framing{LengthPrefix: LengthPrefix{Bytes: 4, Encoding: "ascii"}}},
		"ASCII digits, where the byte order has no meaning": {map[string]any{"frame_length_encoding": "ascii_decimal", "frame_length_size": 3, "frame_length_endian": "little"}, &Framing{LengthPrefix: LengthPrefix{Bytes: 3, Encoding: "ascii"}}},
		"nine digits, more than the definition allows":      {map[string]any{"frame_length_encoding": "ascii_decimal", "frame_length_size": 9}, nil},
		"an encoding held by a placeholder":                 {map[string]any{"frame_length_encoding": "${E}"}, nil},
		"little endian":                                     {map[string]any{"frame_length_endian": "little"}, nil},
		"a network variant":                                 {map[string]any{"variant": "visa"}, nil},
		"a placeholder":                                     {map[string]any{"frame_length_size": "${N}"}, nil},
	} {
		require.Equal(t, c.want, framingOf(c.cfg), name)
	}
}

func TestSpecAddress(t *testing.T) {
	const b = "https://x.example/base/"
	for ref, want := range map[string]string{
		"net:v1.2.0":            "https://x.example/base/net/v1.2.0",
		"examples/specs/a.yaml": "https://x.example/base/examples/specs/a.yaml",
		"./a b.yaml":            "https://x.example/base/a%20b.yaml",
		"net:latest":            "",
		"net":                   "",
		"sha256:" + "00":        "",
		"/etc/fluxrig/a.yaml":   "",
		"../a.yaml":             "",
	} {
		require.Equal(t, want, SpecAddress(b, ref), ref)
	}
	require.Empty(t, SpecAddress("", "net:v1"))
	require.NoError(t, CheckSpecBase(b))
	for _, bad := range []string{"x.example", "ftp://x", "https://u:p@x", "https://x?q=1"} {
		require.Error(t, CheckSpecBase(bad), bad)
	}
}

// The reference spec gives the digest that the definition's example pins, so
// the example stays true for the file the repository ships.
func TestTheExampleOfTheDefinitionPinsTheShippedSpec(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "examples", "specs", "iso8583-v87-ascii.yaml"))
	require.NoError(t, err)
	spec, ok := DescribeSpec(raw, "")
	require.True(t, ok)
	def, err := Definitions.ReadFile("definitions/iso8583-tcp.json")
	require.NoError(t, err)
	require.Contains(t, string(def), spec.SHA256)
	require.Contains(t, string(def), `"version": "`+spec.Version+`"`)
	_, ok = DescribeSpec([]byte("lookup: {}"), "")
	require.False(t, ok)
}
