// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"golang.org/x/mod/semver"
	"gopkg.in/yaml.v3"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/manager"
	"github.com/jaab-tech/fluxrig/pkg/registry"
	"github.com/jaab-tech/fluxrig/pkg/sdk"
)

// The severities of an issue. An error is what the upload refuses; a warning is
// accepted by the upload but would stop an activation, or looks wrong.
const (
	IssueError   = "error"
	IssueWarning = "warning"
)

// ScenarioIssue is one thing wrong, or doubtful, in a scenario document.
type ScenarioIssue struct {
	Severity string `json:"severity" example:"error" enums:"error,warning"`
	Message  string `json:"message" example:"wire \"a.out\": target gear \"b\" is not defined"`
	// Line of the document the issue is about, from 1; 0 when it is about the whole.
	Line int `json:"line,omitempty" example:"12"`
}

// ScenarioValidation is what checking a scenario document finds.
type ScenarioValidation struct {
	// Valid reports that no issue is an error: the upload would accept it.
	Valid bool `json:"valid" example:"true"`
	// Name and Tag are what an upload would file the document under.
	Name   string          `json:"name,omitempty" example:"payment-switch"`
	Tag    string          `json:"tag,omitempty" example:"v1.0.1"`
	Issues []ScenarioIssue `json:"issues"`
}

// handleScenarioValidate checks a scenario document without storing it.
//
//	@Summary		Check a scenario document without storing it
//	@Description	Runs the checks of the upload (YAML, structure, wires, gear configs, name and version, a version that already names other content) and reports every finding with the line it is about. It also warns of what an upload accepts but an activation would refuse, or that looks wrong: a Rack that is not active, a gear type this Mixer does not know, a wire to a port a gear does not declare, a spec that is not in the store. Nothing is stored or changed. The structure checks stop at the first error; the others report all they find. The answer is 200 whether the document is valid or not.
//	@Tags			scenario
//	@Accept			application/yaml
//	@Produce		json
//	@Param			body	body		string	true	"The scenario document, as YAML"
//	@Success		200		{object}	ScenarioValidation
//	@Failure		413		{string}	string	"larger than mixer.max_payload_size"
//	@Router			/scenarios/validate [post]
func (s *Server) handleScenarioValidate(w http.ResponseWriter, r *http.Request) {
	limit := int64(s.cfg.Mixer.MaxPayloadSize)
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	content, err := io.ReadAll(r.Body)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, fmt.Sprintf("the scenario is larger than mixer.max_payload_size (%d bytes)", limit), http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "read error: "+err.Error(), http.StatusBadRequest)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(s.checkScenario(r.Context(), content))
}

func (s *Server) checkScenario(ctx context.Context, content []byte) ScenarioValidation {
	res := ScenarioValidation{Issues: []ScenarioIssue{}}
	add := func(severity string, line int, format string, args ...any) {
		res.Issues = append(res.Issues, ScenarioIssue{Severity: severity, Line: line, Message: fmt.Sprintf(format, args...)})
	}
	done := func() ScenarioValidation {
		res.Valid = true
		for _, i := range res.Issues {
			if i.Severity == IssueError {
				res.Valid = false
				break
			}
		}
		sort.SliceStable(res.Issues, func(a, b int) bool {
			if res.Issues[a].Severity != res.Issues[b].Severity {
				return res.Issues[a].Severity == IssueError
			}
			return res.Issues[a].Line < res.Issues[b].Line
		})
		return res
	}

	var root yaml.Node
	if err := yaml.Unmarshal(content, &root); err != nil {
		add(IssueError, yamlLine(err), "yaml parse error: %v", err)
		return done()
	}
	var sc registry.Scenario
	if err := yaml.Unmarshal(content, &sc); err != nil {
		add(IssueError, yamlLine(err), "yaml parse error: %v", err)
		return done()
	}
	at := indexLines(&root, bytes.Count(content, []byte("\n"))+1)

	if err := sc.Validate(); err != nil {
		add(IssueError, at.of(err.Error()), "%v", err)
	} else if err := s.checkScenarioTaps(&sc); err != nil {
		add(IssueError, at.of(err.Error()), "%v", err)
	}
	for _, g := range sc.Gears {
		if s.gearFactory == nil {
			break
		}
		if err := s.gearFactory.ValidateConfig(g.Type, g.Config); err != nil {
			add(IssueError, at.gear(g.Name), "gear %q: %v", g.Name, err)
		}
	}

	header := manager.ParseHeader(content)
	if header.Name == "" {
		add(IssueError, at.meta, "the scenario declares no name (meta.name)")
	} else {
		res.Name = fluxmsg.SubjectToken(header.Name)
	}
	if header.Version != "" {
		if tag := manager.SemverTag(header.Version); semver.IsValid(tag) {
			res.Tag = tag
		} else {
			add(IssueError, at.version, "the version %q is not a semantic version, such as 1.2.0", header.Version)
		}
	}
	if reader, ok := s.specs.(manager.ScenarioReader); ok && res.Name != "" && res.Tag != "" {
		if stored, err := reader.LoadScenario(ctx, res.Name, res.Tag); err == nil && !bytes.Equal(stored, content) {
			add(IssueError, at.version, "%s:%s already names other content: change the version", res.Name, res.Tag)
		}
	}

	s.warnOfTypesAndPorts(&sc, at, add)
	s.warnOfTargets(ctx, &sc, at, add)
	s.warnOfSpecs(ctx, &sc, at, add)
	return done()
}

type addIssue func(severity string, line int, format string, args ...any)

// warnOfTypesAndPorts names a gear type this Mixer does not know, and a wire to
// a port that the type of its gear does not declare. A gear that declares its
// own ports in config.ports is checked by the structure rules instead.
func (s *Server) warnOfTypesAndPorts(sc *registry.Scenario, at lineIndex, add addIssue) {
	if s.gearFactory == nil {
		return
	}
	gearsByName := map[string]registry.GearSpec{}
	for _, g := range sc.Gears {
		gearsByName[g.Name] = g
		if _, ok := s.gearFactory.Manifest(g.Type); !ok && g.Type != "" {
			add(IssueWarning, at.gear(g.Name), "gear %q: this Mixer knows no gear type %q", g.Name, g.Type)
		}
	}
	for i, w := range sc.Wires {
		for _, end := range []struct {
			ref string
			dir sdk.PortDir
		}{{w.From, sdk.PortOut}, {w.To, sdk.PortIn}} {
			parts := strings.Split(end.ref, ".")
			if len(parts) < 2 {
				continue
			}
			gear, port := parts[len(parts)-2], parts[len(parts)-1]
			g, ok := gearsByName[gear]
			if !ok {
				continue
			}
			if _, own := g.Config["ports"]; own {
				continue
			}
			man, ok := s.gearFactory.Manifest(g.Type)
			if !ok || len(man.Ports) == 0 || declaresPort(man.Ports, end.dir, port) {
				continue
			}
			add(IssueWarning, at.wire(i), "wire %q: gear type %q declares no %s port %q", end.ref, g.Type, end.dir, port)
		}
	}
}

var placeholder = regexp.MustCompile(`<[^>]*>`)

// declaresPort reports whether a port of this direction is declared, by its
// name or by a pattern such as out_<name>.
func declaresPort(ports []sdk.Port, dir sdk.PortDir, name string) bool {
	for _, p := range ports {
		if p.Dir != dir {
			continue
		}
		if !p.Dynamic {
			if p.Name == name {
				return true
			}
			continue
		}
		parts := placeholder.Split(p.Name, -1)
		for i := range parts {
			parts[i] = regexp.QuoteMeta(parts[i])
		}
		if ok, err := regexp.MatchString("^"+strings.Join(parts, "[^.]+")+"$", name); err == nil && ok {
			return true
		}
	}
	return false
}

// warnOfTargets names a deploy target that is not an active Rack, which an
// activation would refuse.
func (s *Server) warnOfTargets(ctx context.Context, sc *registry.Scenario, at lineIndex, add addIssue) {
	if s.reg == nil {
		return
	}
	racks, err := s.reg.List(ctx, "active")
	if err != nil {
		add(IssueWarning, 0, "the Racks could not be listed, so the deploy targets are not checked: %v", err)
		return
	}
	active := map[string]bool{}
	for _, r := range racks {
		active[r.Name] = true
	}
	groups := map[string]bool{}
	for _, r := range sc.Racks {
		if r.Group != "" {
			groups[r.Group] = true
		}
	}
	for _, g := range sc.Gears {
		target, ok := g.Deploy.(string)
		switch {
		case !ok || target == "" || active[target]:
		case groups[target]:
			add(IssueWarning, at.gear(g.Name), "gear %q deploys to the group %q: an activation cannot resolve a group", g.Name, target)
		default:
			add(IssueWarning, at.gear(g.Name), "gear %q deploys to %q, which is not an active Rack: an activation would be refused", g.Name, target)
		}
	}
}

// warnOfSpecs names a spec reference that the store does not hold. A file is
// read by the Rack, so it is not checked here.
func (s *Server) warnOfSpecs(ctx context.Context, sc *registry.Scenario, at lineIndex, add addIssue) {
	if s.specs == nil {
		return
	}
	for _, g := range sc.Gears {
		var ref string
		for _, key := range []string{"spec_path", "spec"} {
			if v, ok := g.Config[key].(string); ok && v != "" {
				ref = v
				break
			}
		}
		if ref == "" || strings.ContainsAny(ref, `/\`) || strings.HasSuffix(ref, ".yaml") || strings.HasSuffix(ref, ".yml") {
			continue
		}
		if _, err := s.specs.Load(ctx, ref); err != nil {
			add(IssueWarning, at.gear(g.Name), "gear %q: the spec %q is not in the store", g.Name, ref)
		}
	}
}

var yamlLineRe = regexp.MustCompile(`line (\d+)`)

func yamlLine(err error) int {
	if m := yamlLineRe.FindStringSubmatch(err.Error()); m != nil {
		n, _ := strconv.Atoi(m[1])
		return n
	}
	return 0
}

// lineIndex says on which line each part of a scenario document starts.
type lineIndex struct {
	meta, version int
	gears         map[string][]int
	wires         []int
	wireEnds      map[string]int
	racks         map[string][]int
}

func child(n *yaml.Node, key string) (keyNode, value *yaml.Node) {
	if n == nil || n.Kind != yaml.MappingNode {
		return nil, nil
	}
	for i := 0; i+1 < len(n.Content); i += 2 {
		if n.Content[i].Value == key {
			return n.Content[i], n.Content[i+1]
		}
	}
	return nil, nil
}

func scalar(n *yaml.Node, key string) string {
	if _, v := child(n, key); v != nil {
		return v.Value
	}
	return ""
}

func indexLines(root *yaml.Node, lines int) lineIndex {
	at := lineIndex{gears: map[string][]int{}, wireEnds: map[string]int{}, racks: map[string][]int{}}
	if len(root.Content) == 0 {
		return at
	}
	doc := root.Content[0]
	if k, meta := child(doc, "meta"); k != nil {
		at.meta, at.version = k.Line, k.Line
		if vk, _ := child(meta, "version"); vk != nil {
			at.version = vk.Line
		}
	}
	if _, gears := child(doc, "gears"); gears != nil {
		for _, g := range gears.Content {
			name := scalar(g, "name")
			at.gears[name] = append(at.gears[name], g.Line)
		}
	}
	if _, racks := child(doc, "racks"); racks != nil {
		for _, r := range racks.Content {
			name := scalar(r, "name")
			at.racks[name] = append(at.racks[name], r.Line)
		}
	}
	if _, wires := child(doc, "wires"); wires != nil {
		for _, w := range wires.Content {
			at.wires = append(at.wires, w.Line)
			for _, end := range []string{scalar(w, "from"), scalar(w, "to")} {
				if _, seen := at.wireEnds[end]; !seen && end != "" {
					at.wireEnds[end] = w.Line
				}
			}
		}
	}
	return at
}

// gear is the line of a gear by name; for a name used twice, the second.
func (at lineIndex) gear(name string) int {
	if l := at.gears[name]; len(l) > 0 {
		return l[len(l)-1]
	}
	return 0
}

func (at lineIndex) wire(i int) int {
	if i >= 0 && i < len(at.wires) {
		return at.wires[i]
	}
	return 0
}

var (
	wireRefRe  = regexp.MustCompile(`(?:wire |invalid wire source: |invalid wire target: )"?([^"\s:]+)"?`)
	wireNumRe  = regexp.MustCompile(`^wire (\d+) missing`)
	gearRefRe  = regexp.MustCompile(`(?:gear name: |gear )"?([A-Za-z0-9_.-]+)"?`)
	rackNameRe = regexp.MustCompile(`rack name: ([^\s]+)`)
)

// of finds the line that a message of the structure rules is about, or 0.
func (at lineIndex) of(msg string) int {
	if strings.Contains(msg, "scenario version is required") {
		return at.meta
	}
	if m := wireNumRe.FindStringSubmatch(msg); m != nil {
		i, _ := strconv.Atoi(m[1])
		return at.wire(i)
	}
	if m := wireRefRe.FindStringSubmatch(msg); m != nil {
		if l, ok := at.wireEnds[m[1]]; ok {
			return l
		}
	}
	if m := rackNameRe.FindStringSubmatch(msg); m != nil {
		if l := at.racks[m[1]]; len(l) > 0 {
			return l[len(l)-1]
		}
	}
	if m := gearRefRe.FindStringSubmatch(msg); m != nil {
		return at.gear(m[1])
	}
	return 0
}
