// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package calm

import (
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"fmt"
	"net/url"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/jaab-tech/fluxrig/pkg/viz/topology"
)

// Definitions holds the interface definitions that a generated document names
// in a definition-url. They are a proposal to CALM
// (https://github.com/finos/calm-schema/issues/75), so fluxrig.org serves them
// until CALM has its own.
//
//go:embed definitions/*.json
var Definitions embed.FS

const (
	// DefinitionBase is where the site serves the interface definitions.
	DefinitionBase = "https://fluxrig.org/schemas/calm/"
	// ISO8583TCPURL is the definition of an ISO 8583 endpoint over TCP.
	ISO8583TCPURL = DefinitionBase + "iso8583-tcp.json"

	specMediaType = "application/yaml"
	specFormat    = "https://fluxrig.org/schemas/spec.core.schema.json"

	gearISO8583IO    = "io_iso8583"
	gearISO8583Codec = "codec_iso8583"
)

// MessageSpec names one exact version of the specification that the messages
// of an interface follow: the version it declares and the digest of its bytes.
// URL is where that version can be read. It is empty when no address is known.
type MessageSpec struct {
	URL       string `json:"url,omitempty"`
	Version   string `json:"version"`
	SHA256    string `json:"sha256"`
	MediaType string `json:"media-type"`
	Format    string `json:"format,omitempty"`
}

// SpecLookup finds the specification behind the spec_path of a codec. It
// reports false for one it cannot read: the document then says nothing about
// the messages of that socket.
type SpecLookup func(ref string) (MessageSpec, bool)

// Option changes what a generated document describes.
type Option func(*generator)

// WithSpecs names the message specification of each ISO 8583 socket.
func WithSpecs(lookup SpecLookup) Option {
	return func(g *generator) { g.specs = lookup }
}

// DescribeSpec reads the version of a spec document and takes its digest. It
// reports false for a document that declares no version.
func DescribeSpec(content []byte, address string) (MessageSpec, bool) {
	var head struct {
		Spec struct {
			Version string `yaml:"version"`
		} `yaml:"spec"`
	}
	if err := yaml.Unmarshal(content, &head); err != nil || head.Spec.Version == "" {
		return MessageSpec{}, false
	}
	sum := sha256.Sum256(content)
	return MessageSpec{
		URL:       address,
		Version:   head.Spec.Version,
		SHA256:    hex.EncodeToString(sum[:]),
		MediaType: specMediaType,
		Format:    specFormat,
	}, true
}

// SpecAddress is the URL of a spec under base: the reference is appended, and
// the version of a store reference becomes a path segment, as in the API of the
// Mixer (name:tag is <base>/name/tag). It is empty with no base, and for a
// reference that does not name one version for good: "latest", a bare name or a
// digest.
func SpecAddress(base, ref string) string {
	if base == "" || ref == "" {
		return ""
	}
	base = strings.TrimRight(base, "/")
	if IsSpecFile(ref) {
		if strings.HasPrefix(ref, "/") || strings.Contains(ref, "..") || strings.Contains(ref, `\`) {
			return "" // a path of one machine is no address under the base
		}
		return base + "/" + (&url.URL{Path: strings.TrimPrefix(ref, "./")}).EscapedPath()
	}
	name, tag, ok := strings.Cut(ref, ":")
	if !ok || name == "" || tag == "" || tag == "latest" || name == "sha256" {
		return ""
	}
	return base + "/" + url.PathEscape(name) + "/" + url.PathEscape(tag)
}

// IsSpecFile tells the path of a file from a reference to the store, by the
// rule the codecs use.
func IsSpecFile(ref string) bool {
	return strings.ContainsAny(ref, `/\`) || strings.HasSuffix(ref, ".yaml") || strings.HasSuffix(ref, ".yml")
}

// CheckSpecBase refuses a base that is not an absolute http or https URL.
func CheckSpecBase(base string) error {
	u, err := url.Parse(base)
	if err != nil {
		return err
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.RawQuery != "" || u.Fragment != "" || u.User != nil {
		return fmt.Errorf("%q is not an http or https address with no user, query or fragment", base)
	}
	return nil
}

// describeMessages adds the message specification to the socket of an ISO 8583
// gear. The specification is the one of the codecs wired to the gear. When they
// name different ones the socket gets none: the document does not guess which
// of them describes a message on the connection.
//
// The full definition needs an address for the specification and one for the
// endpoint, so a socket that lacks either has only the open property.
func (g *generator) describeMessages(s *Interface, n *topology.GearNode, cfg map[string]any) {
	if g.specs == nil || n.Type != gearISO8583IO {
		return
	}
	ref := g.codecSpec(n.Name)
	if ref == "" {
		return
	}
	spec, ok := g.specs(ref)
	if !ok {
		return
	}
	s.MessageSpec = &spec
	if spec.URL == "" || s.Port == 0 || (s.Role == roleClient && s.Host == "") {
		return
	}
	s.DefinitionURL = ISO8583TCPURL
	s.Config = &EndpointConfig{
		Host: s.Host, Port: s.Port, Role: s.Role,
		Protocol: EndpointProtocol{Name: "ISO 8583", Framing: framingOf(cfg), MessageSpec: spec},
	}
}

// codecSpec is the spec_path that every ISO 8583 codec wired to a gear names,
// or "" when there is none or they differ.
func (g *generator) codecSpec(gear string) string {
	found := ""
	for _, w := range g.m.Wires {
		other := ""
		switch gear {
		case w.FromGear:
			other = w.ToGear
		case w.ToGear:
			other = w.FromGear
		}
		peer := g.m.Gears[other]
		if peer == nil || peer.Type != gearISO8583Codec {
			continue
		}
		ref := firstString(g.gearConfig(other), "spec_path")
		if ref == "" || ref == found {
			continue
		}
		if found != "" {
			return ""
		}
		found = ref
	}
	return found
}

// EndpointConfig is the config of an interface that follows ISO8583TCPURL.
type EndpointConfig struct {
	Host     string           `json:"host,omitempty"`
	Port     int              `json:"port"`
	Role     string           `json:"role"`
	Protocol EndpointProtocol `json:"protocol"`
}

// EndpointProtocol says what the endpoint uses.
type EndpointProtocol struct {
	Name        string      `json:"name"`
	Framing     *Framing    `json:"framing,omitempty"`
	MessageSpec MessageSpec `json:"message-specification"`
}

// Framing says how a message is delimited on the connection.
type Framing struct {
	LengthPrefix LengthPrefix `json:"length-prefix"`
	HeaderBytes  int          `json:"header-bytes,omitempty"`
}

// LengthPrefix is the length field before each message.
type LengthPrefix struct {
	Bytes          int    `json:"bytes"`
	Encoding       string `json:"encoding"`
	IncludesPrefix bool   `json:"includes-prefix,omitempty"`
}

// framingOf reads the framing of an io_iso8583 gear, with the defaults of the
// gear. It is nil when the definition cannot express it: a little-endian
// length, a length of more than eight bytes, or a variant whose header the
// gear itself decides.
func framingOf(cfg map[string]any) *Framing {
	if v := firstString(cfg, "variant"); v != "" && v != "generic" {
		return nil
	}
	encoding, defaultSize := "binary", 2
	switch firstString(cfg, "frame_length_encoding") {
	case "", "binary":
		if v := firstString(cfg, "frame_length_endian"); v != "" && v != "big" {
			return nil
		}
	case "ascii_decimal":
		// One byte for each digit. The gear ignores the byte order here.
		encoding, defaultSize = "ascii", 4
	default:
		return nil
	}
	size, okSize := intOf(cfg, "frame_length_size", defaultSize)
	header, okHeader := intOf(cfg, "protocol_header_size", 0)
	tpdu, okTPDU := intOf(cfg, "tpdu_length", 5)
	if !okSize || !okHeader || !okTPDU || size < 1 || size > 8 || header < 0 || tpdu < 0 {
		return nil
	}
	if on, _ := cfg["tpdu_enabled"].(bool); on {
		header = tpdu // the gear reads a TPDU in place of its own header
	}
	includes, _ := cfg["frame_includes_header"].(bool)
	return &Framing{
		LengthPrefix: LengthPrefix{Bytes: size, Encoding: encoding, IncludesPrefix: includes},
		HeaderBytes:  header,
	}
}

// intOf reads a number of a gear's configuration. Absent and zero give the
// default. It reports false for a value that is not a number, such as one that
// still holds a placeholder.
func intOf(cfg map[string]any, key string, def int) (int, bool) {
	v, ok := cfg[key]
	if !ok || v == nil {
		return def, true
	}
	n, ok := v.(int)
	if !ok {
		return 0, false
	}
	if n == 0 {
		return def, true
	}
	return n, true
}
