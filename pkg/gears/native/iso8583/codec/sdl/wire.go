// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package sdl

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/moov-io/iso8583"
	"github.com/moov-io/iso8583/specs"
	"gopkg.in/yaml.v3"
)

// A spec keeps the two layers in one file, distinguished by key rather
// than by location: wire keys are Moov's own vocabulary, carried verbatim, and
// everything else is fluxrig's semantic layer. Stripping the semantic keys
// therefore derives a pure Moov document, which is what makes the wire half a
// consumed commodity rather than a reimplementation — and what the strip test
// asserts.
//
// `description` is NOT stripped, and that is the fix for a defect this list
// caused. It is Moov's word for an element's label, and a named base carries one
// for every field it declares. Deleting it here threw all of them away, which is
// why the semantic layer had to restate twenty-three labels that already
// existed: the same string in two places, drifting apart the first time one was
// corrected.
//
// The semantic layer says `name` for a label and `meaning` for the prose, so
// neither collides with Moov's word any more. `name` is still translated on the
// way out, because a spec that overrides a base's label has to say so in Moov's
// vocabulary.
var semanticFieldKeys = map[string]bool{
	"alias":       true,
	"crypto":      true,
	"meaning":     true,
	"format":      true,
	"log_mask":    true,
	"name":        true,
	"scope":       true,
	"sensitivity": true,
	"values_ref":  true,
	"validValues": true,
}

// stripSemantic returns the wire half of a field entry: Moov's keys, verbatim,
// with the label translated and composites rewritten.
func stripSemantic(in map[string]any) (map[string]any, error) {
	out := make(map[string]any, len(in))
	for k, v := range in {
		if k == "subfields" {
			continue // handled below; the shape differs from Moov's
		}
		if !semanticFieldKeys[k] {
			out[k] = v
		}
	}
	if name, ok := in["name"].(string); ok && name != "" {
		out["description"] = name
	}

	subs, ok := in["subfields"].(map[string]any)
	if !ok {
		return out, nil
	}

	// A composite carries its parts' encoding on the parent, which is convenient
	// to author and is exactly what Moov rejects: a Composite spec must have a nil
	// Enc, because the encoding belongs to each part. Push it down rather than
	// dropping it -- deleting the key would compile and then read the parts with
	// the wrong encoding, which no test downstream would attribute to the
	// stripper.
	partEnc, _ := out["enc"].(string)
	delete(out, "enc")

	layout, _ := subs["layout"].(string)
	parts, _ := subs["parts"].([]any)

	// Two shapes reach here. fluxrig's authoring form describes a composite with
	// `layout` and a `parts` list; Moov's own form is a map of subfield entries
	// beside a `tag`. The second is the wire vocabulary this loader claims to
	// accept verbatim, so it passes through with only its semantic keys removed.
	if layout == "" && len(parts) == 0 {
		out["enc"] = partEnc // put it back: Moov-shaped composites carry their own
		if partEnc == "" {
			delete(out, "enc")
		}
		moovSubs := make(map[string]any, len(subs))
		for key, raw := range subs {
			sf, ok := raw.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("subfield %q is not a mapping", key)
			}
			w, err := stripSemantic(sf)
			if err != nil {
				return nil, fmt.Errorf("subfield %q: %w", key, err)
			}
			moovSubs[key] = w
		}
		out["subfields"] = moovSubs
		return out, nil
	}

	if len(parts) == 0 {
		return nil, fmt.Errorf("composite declares layout %q with no parts", layout)
	}

	// A positional layout on a field that is not a Composite, such as a
	// processing code a base declares as Numeric, keeps the field's own type and
	// encoding. The parts only say where each one sits in the value: Moov packs
	// and reads the field whole, so a short processing code is still padded the
	// way the base says. Moving the encoding down to the parts, as a composite
	// needs, left such a field with no encoding of its own, and a BCD field then
	// read as ASCII once something filled the gap.
	declared, _ := out["type"].(string)
	if layout == "positional" && declared != "Composite" {
		if partEnc != "" {
			out["enc"] = partEnc
		}
	}
	// A repeating group is one group of parts written up to `max` times. Moov
	// reads a composite's parts once, so a repeating field cannot be one.
	if _, repeats := subs["repeat"]; repeats && declared == "Composite" {
		return nil, fmt.Errorf("a repeating %s layout cannot be type Composite: Moov reads the parts once; leave the field its own type", layout)
	}

	moovSubs := make(map[string]any, len(parts))
	tag := map[string]any{"sort": "StringsByInt"}

	switch layout {
	case "tlv":
		// BER-TLV: each part is keyed by its tag. Preservation of undeclared tags
		// needs BOTH flags -- the store logic is nested inside the skip branch, so
		// setting store alone silently does nothing and unknown tags become a
		// decode error instead.
		// Three answers to a tag nobody declared, and they are genuinely three.
		// Preserving needs both flags: the storing logic sits inside the skipping
		// branch, so setting store alone does nothing and the tag becomes a decode
		// error instead — which is the opposite of what was asked for.
		switch policy, _ := subs["unknown_tags"].(string); policy {
		case "preserve":
			tag["skipUnknownTLVTags"] = true
			tag["storeUnknownTLVTags"] = true
		case "drop":
			// Read it and discard it: the message parses, and what nobody
			// declared does not travel any further.
			tag["skipUnknownTLVTags"] = true
		case "reject", "":
			// A tag outside the declared set fails the message. This is the
			// default, and it is the right default for an endpoint that owns the
			// protocol — not for a switch in the middle of one.
		}
		tag["enc"] = "BerTLVTag"
		for _, raw := range parts {
			part, ok := raw.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("composite part is not a mapping")
			}
			key, _ := part["tag"].(string)
			if key == "" {
				return nil, fmt.Errorf("tlv composite part has no tag")
			}
			moovSubs[key] = wirePart(part, tlvPartDefaults, 0)
		}
	case "positional":
		// Ordered slices of a fixed-width field. The document expresses each part
		// as a character range; Moov reads subfields in key order, so the range
		// becomes an ordinal key and a length.
		for i, raw := range parts {
			part, ok := raw.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("composite part is not a mapping")
			}
			from, okF := toInt(part["from"])
			to, okT := toInt(part["to"])
			if !okF || !okT || to < from {
				return nil, fmt.Errorf("positional part %d has no usable from/to range", i+1)
			}
			moovSubs[fmt.Sprint(i+1)] = wirePart(part, positionalPartDefaults(partEnc), to-from+1)
		}
	default:
		return nil, fmt.Errorf("unsupported composite layout %q", layout)
	}

	out["tag"] = tag
	out["subfields"] = moovSubs
	return out, nil
}

// tlvPartDefaults are what a part of a BER-TLV composite is unless it says
// otherwise: bytes, with the BER length in front of the value. A BER-TLV value
// is bytes whatever the field around it carries, so the parent's encoding does
// not reach these parts. A fixed ASCII prefix, the default of a positional
// part, wrote each value with no length at all, and no peer reads that as
// BER-TLV.
var tlvPartDefaults = map[string]any{"type": "Binary", "enc": "Binary", "prefix": "BerTLV"}

// positionalPartDefaults are what a part of a positional composite is unless it
// says otherwise: a fixed-length string, in the encoding the composite declares.
func positionalPartDefaults(parentEnc string) map[string]any {
	d := map[string]any{"type": "String", "prefix": "ASCII.Fixed"}
	if parentEnc != "" {
		d["enc"] = parentEnc
	}
	return d
}

// wirePart renders one composite part in Moov's vocabulary. What the part does
// not declare comes from the defaults of its layout, and its length from its
// range when it has one.
func wirePart(part map[string]any, defaults map[string]any, derivedLen int) map[string]any {
	w := make(map[string]any, len(defaults)+3)
	for k, v := range defaults {
		w[k] = v
	}
	for k, v := range part {
		switch k {
		case "type", "length", "enc", "prefix", "padding":
			w[k] = v
		case "name":
			if s, ok := v.(string); ok && s != "" {
				w["description"] = s
			}
		}
	}
	if _, ok := w["length"]; !ok && derivedLen > 0 {
		w["length"] = derivedLen
	}
	return w
}

func toInt(v any) (int, bool) {
	switch n := v.(type) {
	case int:
		return n, true
	case int64:
		return int(n), true
	case float64:
		return int(n), true
	}
	return 0, false
}

// wireBases are the wire layers a spec may name instead of restating. Resolving
// against the linked library rather than a copied file is the point: the base
// cannot drift from upstream, and an update arrives with the dependency bump.
var wireBases = map[string]*iso8583.MessageSpec{
	"moov:spec87ascii": specs.Spec87ASCII,
	"moov:spec87hex":   specs.Spec87Hex,
}

// WireDocument derives a pure Moov spec document from a v2 fluxrig spec.
//
// Two shapes produce one: a spec that states its fields inline, and a spec that
// names a base and declares only its differences. The second is the reason the
// base can be consumed rather than copied, so the delta stays reviewable in one
// place instead of dissolving into a restated file.
// WireDocument renders the spec's wire layer as a Moov wire document.
//
// The layer can come from three places and they compose into one resolution:
// a named Moov base, a wire document on disk beside the spec, or the `wire.fields`
// block itself. Whatever the source produced, `wire.fields` is merged over it —
// so a dialect of a standard spec states only its differences, and a spec with no
// upstream base states everything, in the same place and the same vocabulary.
//
// baseDir is the directory holding the spec, and is what a file source resolves
// against.
// WireResolver fetches a wire document named as a store reference. A wire layer
// deployed as an artefact carries a version, and a reference that resolved one
// should be able to say which.
type WireResolver func(ref string) ([]byte, error)

// wireResolver is set per call rather than threaded through every signature: it
// is optional, and a spec that names a base or a file needs none.
var wireResolver WireResolver

// SetWireResolver installs the resolver used for store-referenced wire
// documents. It is process-wide because a Rack runs one store.
func SetWireResolver(r WireResolver) { wireResolver = r }

func WireDocument(data []byte, baseDir string) ([]byte, error) {
	var doc struct {
		Spec struct {
			Name   string                    `yaml:"name"`
			Wire   wireBlock                 `yaml:"wire"`
			Fields map[string]map[string]any `yaml:"fields"`
		} `yaml:"spec"`
	}
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("parse spec document: %w", err)
	}
	if f := doc.Spec.Wire.Format; f != "" && f != "moov" {
		return nil, fmt.Errorf("unsupported wire format %q", f)
	}

	fields, baseName, err := baseWireFields(doc.Spec.Wire.Source, baseDir)
	if err != nil {
		return nil, err
	}

	// A field's own wire attributes, declared under spec.fields, override both the
	// source and spec.wire.fields for that field. The wire section may be absent
	// altogether when the fields carry their attributes.
	inline, err := fieldWireAttributes(doc.Spec.Fields)
	if err != nil {
		return nil, err
	}
	delta, err := canonicalFieldKeys(doc.Spec.Wire.Fields)
	if err != nil {
		return nil, fmt.Errorf("spec.wire.fields: %w", err)
	}

	// Layers, lowest first: the source base, then spec.wire.fields, then the
	// field's own attributes. The field entry wins over the included file. Each
	// override is merged before translating, not after: an override carries only
	// what differs, so a composite's delta names its parts and relies on the base
	// for length, prefix and the encoding its parts inherit. Translating the delta
	// alone would lose all three and produce a field Moov rejects.
	ids := make(map[string]bool)
	for id := range fields {
		ids[id] = true
	}
	for id := range delta {
		ids[id] = true
	}
	for id := range inline {
		ids[id] = true
	}
	for id := range ids {
		merged := make(map[string]any, len(fields[id])+len(delta[id])+len(inline[id]))
		for _, layer := range []map[string]any{fields[id], delta[id], inline[id]} {
			for k, v := range layer {
				merged[k] = v
			}
		}
		fields[id] = merged
	}

	if len(fields) == 0 {
		return nil, fmt.Errorf("spec names no wire source and declares no wire fields")
	}

	out := make(map[string]any, len(fields))
	for id, f := range fields {
		w, err := stripSemantic(f)
		if err != nil {
			return nil, fmt.Errorf("wire field %s: %w", id, err)
		}
		out[id] = w
	}

	name := doc.Spec.Name
	if name == "" {
		name = baseName
	}
	return yaml.Marshal(map[string]any{"name": name, "fields": out})
}

// keepPartedEncodings gives back the encoding of each field that has
// positional parts and is not a Composite, such as a processing code. Moov's
// importer reads `enc` only from a field with no subfields, so such a field
// compiled with no encoding at all: Moov's own packer then failed on it, and
// a gear that filled the gap with ASCII read a BCD field wrongly. The wire
// document still names the encoding, so it is set here from there.
func keepPartedEncodings(wire []byte, moovSpec *iso8583.MessageSpec) error {
	var doc struct {
		Fields map[string]struct {
			Type      string         `yaml:"type"`
			Enc       string         `yaml:"enc"`
			Subfields map[string]any `yaml:"subfields"`
		} `yaml:"fields"`
	}
	if err := yaml.Unmarshal(wire, &doc); err != nil {
		return fmt.Errorf("read wire layer: %w", err)
	}
	for key, f := range doc.Fields {
		if len(f.Subfields) == 0 || f.Type == "Composite" || f.Enc == "" {
			continue
		}
		id, err := strconv.Atoi(key)
		if err != nil {
			return fmt.Errorf("wire field key %q is not a number", key)
		}
		compiled, ok := moovSpec.Fields[id]
		if !ok || compiled == nil || compiled.Spec() == nil || compiled.Spec().Enc != nil {
			continue
		}
		enc, ok := specs.EncodingsExtToInt[f.Enc]
		if !ok {
			return fmt.Errorf("wire field %d: unknown encoding %q", id, f.Enc)
		}
		compiled.Spec().Enc = enc
	}
	return nil
}

// wireFieldKeys are the attributes a field entry may declare on the wire: the
// keys `wire.fields` takes too. They sit next to the field's name and meaning, so
// one field has one definition.
var wireFieldKeys = []string{"type", "length", "enc", "prefix", "padding"}

// fieldWireAttributes returns the wire attributes each field declares in its own
// `wire:` subsection, keyed by canonical field number. A field with none has no
// entry. Any other key under `wire:` is refused, so a misspelt attribute cannot
// be silently dropped.
func fieldWireAttributes(entries map[string]map[string]any) (map[string]map[string]any, error) {
	out := make(map[string]map[string]any)
	for id, entry := range entries {
		canon, err := canonicalFieldID(id)
		if err != nil {
			return nil, fmt.Errorf("spec.fields: %w", err)
		}
		raw, declared := entry["wire"]
		if !declared {
			continue
		}
		sub, ok := raw.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("field %s: wire must be a subsection of wire attributes", canon)
		}
		attrs := make(map[string]any, len(sub))
		for k, v := range sub {
			if !isWireFieldKey(k) && k != "subfields" {
				return nil, fmt.Errorf("field %s: wire attribute %q is not one of %s, subfields", canon, k, strings.Join(wireFieldKeys, ", "))
			}
			attrs[k] = v
		}
		if len(attrs) > 0 {
			out[canon] = attrs
		}
	}
	return out, nil
}

// A composite's wire subsection carries subfields: its parts' positional ranges
// (from, to) and each part's encoding. The names and value sets of the parts are
// in the semantic subfields of the same field.
func isWireFieldKey(k string) bool {
	for _, w := range wireFieldKeys {
		if k == w {
			return true
		}
	}
	return false
}

// canonicalFieldKeys re-keys a field map by canonical field number, so "2" and
// "02" name the same field.
func canonicalFieldKeys(in map[string]map[string]any) (map[string]map[string]any, error) {
	out := make(map[string]map[string]any, len(in))
	for id, v := range in {
		canon, err := canonicalFieldID(id)
		if err != nil {
			return nil, err
		}
		out[canon] = v
	}
	return out, nil
}

// canonicalFieldID returns a field number's canonical form.
func canonicalFieldID(id string) (string, error) {
	n, err := strconv.Atoi(id)
	if err != nil {
		return "", fmt.Errorf("field key %q is not a number", id)
	}
	return strconv.Itoa(n), nil
}

// wireBlock is the spec's `wire` section: where the wire layer comes from, and
// the fields that override it.
type wireBlock struct {
	Source string                    `yaml:"source"`
	Format string                    `yaml:"format"`
	Fields map[string]map[string]any `yaml:"fields"`
}

// baseWireFields resolves `wire.source`. An empty source is not an error: it
// means the spec carries its whole wire layer in `wire.fields`.
func baseWireFields(source, baseDir string) (map[string]map[string]any, string, error) {
	if source == "" {
		return map[string]map[string]any{}, "", nil
	}

	var raw []byte
	if isStoreRef(source) {
		if wireResolver == nil {
			return nil, "", fmt.Errorf(
				"wire source %q names a stored artefact, but no store is available to resolve it", source)
		}
		b, err := wireResolver(source)
		if err != nil {
			return nil, "", fmt.Errorf("resolve wire source %q from the store: %w", source, err)
		}
		raw = b
	} else if strings.HasPrefix(source, "moov:") {
		base, ok := wireBases[source]
		if !ok {
			return nil, "", fmt.Errorf("unknown wire source %q; known: moov:spec87ascii, moov:spec87hex", source)
		}
		b, err := specs.ExportYAML(base)
		if err != nil {
			return nil, "", fmt.Errorf("render wire base %q: %w", source, err)
		}
		raw = b
	} else {
		b, err := readSpecRelative(source, baseDir)
		if err != nil {
			return nil, "", err
		}
		raw = b
	}

	var doc struct {
		Name   string                    `yaml:"name"`
		Fields map[string]map[string]any `yaml:"fields"`
	}
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, "", fmt.Errorf("parse wire source %q: %w", source, err)
	}
	if len(doc.Fields) == 0 {
		return nil, "", fmt.Errorf("wire source %q declares no fields", source)
	}
	if doc.Fields == nil {
		doc.Fields = map[string]map[string]any{}
	}
	return doc.Fields, doc.Name, nil
}

// isStoreRef reports whether a source names a stored artefact rather than a
// named base or a file: `name:tag`, or a bare content hash. A path has a
// separator or an extension; a named base carries the `moov:` scheme.
func isStoreRef(source string) bool {
	if strings.HasPrefix(source, "moov:") {
		return false
	}
	if strings.ContainsAny(source, `/\`) || strings.HasSuffix(source, ".yaml") || strings.HasSuffix(source, ".yml") {
		return false
	}
	if i := strings.LastIndex(source, ":"); i > 0 && i < len(source)-1 {
		return true
	}
	return len(source) >= 32 && isHexString(source)
}

func isHexString(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return len(s) > 0
}

// specRelative checks a file wire source against the spec's own directory and
// returns the cleaned name relative to it. A spec is deployed to Racks by the
// Mixer, so the path it names is untrusted input: an absolute path or one
// climbing out of the spec's directory would let a deployed scenario read files
// the operator never meant to expose. This check gives the clear refusals.
// readSpecRelative enforces the same bound through the OS.
func specRelative(rel, baseDir string) (string, error) {
	if baseDir == "" {
		return "", fmt.Errorf(
			"wire source %q is a path, and this spec was resolved from the store rather than from disk; "+
				"name a base with `moov:` or carry the wire layer in `wire.fields`", rel)
	}
	if filepath.IsAbs(rel) {
		return "", fmt.Errorf("wire source %q must be relative to the spec", rel)
	}
	name := filepath.Clean(rel)
	if !filepath.IsLocal(name) {
		return "", fmt.Errorf("wire source %q resolves outside the spec's directory", rel)
	}
	return name, nil
}

// readSpecRelative reads a file wire source through an os.Root opened on the
// spec's directory. The root refuses any name that leaves the directory, and
// that includes a symlink inside it that points outside. A prefix check on the
// path cannot see where a symlink leads.
func readSpecRelative(source, baseDir string) ([]byte, error) {
	name, err := specRelative(source, baseDir)
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(baseDir)
	if err != nil {
		return nil, fmt.Errorf("open the spec's directory for wire source %q: %w", source, err)
	}
	defer func() { _ = root.Close() }()
	b, err := root.ReadFile(name)
	if err != nil {
		return nil, fmt.Errorf("read wire source %q: %w", source, err)
	}
	return b, nil
}

// load compiles a v2 document: the wire half through Moov, the semantic half
// into FieldMeta. Nothing here reimplements the wire codec.
func load(data []byte, baseDir, specHash string) (*iso8583.MessageSpec, *FieldMeta, error) {
	wire, err := WireDocument(data, baseDir)
	if err != nil {
		return nil, nil, err
	}
	moovSpec, err := specs.ImportYAML(wire)
	if err != nil {
		return nil, nil, fmt.Errorf("wire layer rejected by moov: %w", err)
	}
	if err := keepPartedEncodings(wire, moovSpec); err != nil {
		return nil, nil, err
	}

	var doc struct {
		Spec struct {
			ID       string `yaml:"id"`
			Version  string `yaml:"version"`
			Protocol string `yaml:"protocol"`
			Fields   map[int]struct {
				Alias       string `yaml:"alias"`
				LogMask     bool   `yaml:"log_mask"`
				Sensitivity string `yaml:"sensitivity"`
				// Composite parts are a list under `subfields.parts`, not a map:
				// TLV parts are keyed by tag, positional ones by their range, and
				// neither is a field number. Aliases on parts are optional and the
				// reference spec does not use them yet, so this reads what exists
				// and stays quiet about what does not.
				Subfields struct {
					Parts []struct {
						Tag   string `yaml:"tag"`
						Alias string `yaml:"alias"`
					} `yaml:"parts"`
				} `yaml:"subfields"`
			} `yaml:"fields"`
		} `yaml:"spec"`
	}
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return nil, nil, fmt.Errorf("parse semantic layer: %w", err)
	}

	// Layer ownership, enforced rather than documented: a field entry under
	// `spec.fields` carries semantics only. Letting a wire key through there would
	// make the two layers fuse silently, and the failure would surface much later
	// as a field that parses differently than the wire document says it does.
	if err := rejectWireKeysInSemanticLayer(data); err != nil {
		return nil, nil, err
	}
	if err := rejectTaggedExpressions(data); err != nil {
		return nil, nil, err
	}

	// Every cross-reference the semantic layer makes, checked once, here. A spec
	// that names something it never declared must fail the whole load: a Rack
	// that accepted it has already told the Mixer it is serving that protocol,
	// and discovering the gap per transaction is discovering it in production.
	var semantic specDoc
	if err := yaml.Unmarshal(data, &semantic); err != nil {
		return nil, nil, fmt.Errorf("parse semantic layer: %w", err)
	}
	if err := resolveReferences(&semantic); err != nil {
		return nil, nil, err
	}

	protocol := doc.Spec.Protocol
	if protocol == "" {
		protocol = "iso8583"
	}
	// A spec states a contract, and a contract with no version is one nobody can
	// refer to. Scenarios have refused an empty version since they existed; the
	// schema asked the same of specs and nothing enforced it, so a spec with no
	// version at all loaded clean.
	if err := validateSpecVersion(doc.Spec.ID, doc.Spec.Version); err != nil {
		return nil, nil, err
	}

	meta := &FieldMeta{
		SpecHash:    specHash,
		SpecID:      doc.Spec.ID,
		SpecVersion: doc.Spec.Version,
		Protocol:    protocol,
		Aliases:     make(map[int]string),
		SubAliases:  make(map[int]map[string]string),
		IDByAlias:   make(map[string]int),
		SecureIDs:   make(map[int]bool),
		CorrelateOn: append([]string(nil), semantic.Spec.Messages.CorrelateOn...),
		Flows:       make(map[string]MessageFlow, len(semantic.Spec.Messages.Catalog)),
	}
	for code, m := range semantic.Spec.Messages.Catalog {
		meta.Flows[code] = MessageFlow{Flow: m.Flow, PairsWith: m.PairsWith}
	}

	ids := make([]int, 0, len(doc.Spec.Fields))
	for id := range doc.Spec.Fields {
		ids = append(ids, id)
	}
	sort.Ints(ids)

	for _, id := range ids {
		f := doc.Spec.Fields[id]
		if f.Alias != "" {
			meta.Aliases[id] = f.Alias
			meta.IDByAlias[f.Alias] = id
		}
		// A field is secure if it says so directly, or if its PCI classification
		// makes it so. Deriving from `sensitivity` is the point of carrying the
		// classification: a spec that marks DE 2 as `pan` should not also have to
		// remember to set log_mask, and forgetting one of the two is exactly how a
		// PAN reaches a log.
		if f.LogMask || isSensitive(f.Sensitivity) {
			meta.SecureIDs[id] = true
		}
		if len(f.Subfields.Parts) > 0 {
			subs := make(map[string]string)
			for i, sf := range f.Subfields.Parts {
				if sf.Alias == "" {
					continue
				}
				key := sf.Tag
				if key == "" {
					key = fmt.Sprint(i + 1) // positional parts are keyed by ordinal
				}
				subs[key] = sf.Alias
			}
			if len(subs) > 0 {
				meta.SubAliases[id] = subs
			}
		}
	}
	return moovSpec, meta, nil
}

// isSensitive reports whether a PCI classification implies the value must never
// reach a log or an analytics store in the clear. `none` and an absent value do
// not; everything the schema enumerates does.
func isSensitive(class string) bool {
	switch class {
	case "pan", "chd", "sad", "pii":
		return true
	default:
		return false
	}
}

// semanticLayerRefusedKeys are the keys that are not a field's attributes in any
// layer. `tag` belongs to a composite's parts. `description` is Moov's label, and
// the semantic `name` already supplies it. A field's wire attributes (type,
// length, enc, prefix, padding) are allowed under spec.fields: they are declared
// once, there, or in wire.fields, never in both.
var semanticLayerRefusedKeys = []string{"tag", "description"}

// wireKeyHint says what to write instead, for the keys where "it belongs in the
// wire layer" is true and unhelpful. `description` is the whole reason this
// exists: someone arriving from Moov writes the key they know for a label, and
// without a hint the error tells them where it does not go and not where it does.
var wireKeyHint = map[string]string{
	"description": "the wire layer uses `description` for an element's label and already carries one " +
		"for every field a named base declares. Override it with `name`, or write the prose as `meaning`",
}

func rejectWireKeysInSemanticLayer(data []byte) error {
	var doc struct {
		Spec struct {
			Fields map[string]map[string]any `yaml:"fields"`
		} `yaml:"spec"`
	}
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return fmt.Errorf("parse spec document: %w", err)
	}
	ids := make([]int, 0, len(doc.Spec.Fields))
	byID := map[int]map[string]any{}
	for id, f := range doc.Spec.Fields {
		n, err := strconv.Atoi(id)
		if err != nil {
			return fmt.Errorf("field key %q is not a number", id)
		}
		ids = append(ids, n)
		byID[n] = f
	}
	sort.Ints(ids)

	for _, id := range ids {
		for _, k := range wireFieldKeys {
			if _, found := byID[id][k]; found {
				return fmt.Errorf("field %d declares %q directly under the field; wire attributes go under the field's wire: subsection", id, k)
			}
		}
		for _, k := range semanticLayerRefusedKeys {
			if _, found := byID[id][k]; found {
				if hint, ok := wireKeyHint[k]; ok {
					return fmt.Errorf("field %d declares %q under spec.fields: %s", id, k, hint)
				}
				return fmt.Errorf(
					"field %d declares %q under spec.fields, which takes no such key; a composite's parts are declared under subfields",
					id, k)
			}
		}
	}
	return nil
}

// expressionKeys are the keys whose value is a condition the codec evaluates.
var expressionKeys = map[string]bool{"when": true, "assert": true}

// rejectTaggedExpressions refuses a condition that YAML did not read as text.
// An unquoted `when: !present(55)` is a YAML tag followed by nothing: it decodes
// to the empty string without an error, and an empty condition is no condition,
// so the rule then applies to every message. The author wrote the opposite.
func rejectTaggedExpressions(data []byte) error {
	var root yaml.Node
	if err := yaml.Unmarshal(data, &root); err != nil {
		return fmt.Errorf("parse spec document: %w", err)
	}
	var walk func(n *yaml.Node) error
	walk = func(n *yaml.Node) error {
		if n.Kind == yaml.MappingNode {
			for i := 0; i+1 < len(n.Content); i += 2 {
				key, val := n.Content[i], n.Content[i+1]
				if expressionKeys[key.Value] && val.Kind == yaml.ScalarNode && !strings.HasPrefix(val.Tag, "!!") {
					return fmt.Errorf(
						"line %d: %s starts with %q, which YAML reads as a tag and not as the expression; quote it: %s: \"%s\"",
						val.Line, key.Value, val.Tag, key.Value, strings.TrimSpace(val.Tag+" "+val.Value))
				}
			}
		}
		for _, c := range n.Content {
			if err := walk(c); err != nil {
				return err
			}
		}
		return nil
	}
	return walk(&root)
}
