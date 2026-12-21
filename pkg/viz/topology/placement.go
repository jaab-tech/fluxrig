// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package topology

import (
	"fmt"
	"sort"
	"strings"
)

// The labels of an I/O gear that describe the far side of its socket, when
// that socket leaves the scenario. The placement keys of the scenario place it.
const (
	FarSideNameKey     = "name"
	FarSidePlayedByKey = "played_by"

	// Deprecated spellings, read for one minor release.
	deprecatedPeerKey         = "peer"
	deprecatedPeerPlayedByKey = "peer_played_by"
)

// placer completes the placement path of a Rack, an external endpoint or the
// Mixer from what the Racks of the scenario declare. It never invents a
// value: a level is filled only when every declaration that shares a deeper
// level agrees on it.
type placer struct {
	levels []string
	decls  [][]string // per Rack, one value per level ("" when not given)
}

// placementLevels are the label keys of the hierarchy. A scenario without
// placement keeps the one level it always had.
func placementLevels(meta Meta) ([]string, []string) {
	if len(meta.Placement) == 0 {
		return []string{ZoneLabelKey}, nil
	}
	var levels, problems []string
	seen := map[string]bool{}
	for _, k := range meta.Placement {
		k = strings.TrimSpace(k)
		switch {
		case k == "":
			problems = append(problems, "meta.placement has an empty level, ignored")
		case seen[k]:
			problems = append(problems, fmt.Sprintf("meta.placement names %q twice, the second is ignored", k))
		default:
			seen[k] = true
			levels = append(levels, k)
		}
	}
	if len(levels) == 0 {
		return []string{ZoneLabelKey}, problems
	}
	return levels, problems
}

func newPlacer(levels []string, racks []Rack) *placer {
	p := &placer{levels: levels}
	for _, r := range racks {
		if d := p.given(r.Labels); d != nil {
			p.decls = append(p.decls, d)
		}
	}
	return p
}

// given is the path the labels state, or nil when they name no level.
func (p *placer) given(labels map[string]string) []string {
	path := make([]string, len(p.levels))
	named := false
	for i, k := range p.levels {
		path[i] = strings.TrimSpace(labels[k])
		named = named || path[i] != ""
	}
	if !named {
		return nil
	}
	return path
}

// resolve completes the path the labels state. It returns nil when the labels
// name no level, and a problem when a level has more than one candidate.
func (p *placer) resolve(who string, labels map[string]string) ([]string, string) {
	path := p.given(labels)
	if path == nil {
		return nil, ""
	}
	for changed := true; changed; {
		changed = false
		for j := range path {
			if path[j] != "" {
				continue
			}
			cands := p.candidates(path, j)
			switch len(cands) {
			case 0:
			case 1:
				path[j] = cands[0]
				changed = true
			default:
				k := p.deepest(path)
				return nil, fmt.Sprintf("%s: %s %q is in more than one %s (%s), so it cannot be placed",
					who, p.levels[k], path[k], p.levels[j], strings.Join(cands, ", "))
			}
		}
	}
	return path, ""
}

// candidates are the values that the declarations consistent with path give to
// level j, counting only those that share a deeper level with it.
func (p *placer) candidates(path []string, j int) []string {
	set := map[string]bool{}
	for _, d := range p.decls {
		if d[j] == "" || !consistent(d, path) || !sharesBelow(d, path, j) {
			continue
		}
		set[d[j]] = true
	}
	out := make([]string, 0, len(set))
	for v := range set {
		out = append(out, v)
	}
	sort.Strings(out)
	return out
}

func consistent(a, b []string) bool {
	for i := range a {
		if a[i] != "" && b[i] != "" && a[i] != b[i] {
			return false
		}
	}
	return true
}

func sharesBelow(d, path []string, j int) bool {
	for k := j + 1; k < len(path); k++ {
		if path[k] != "" && d[k] == path[k] {
			return true
		}
	}
	return false
}

func (p *placer) deepest(path []string) int {
	for k := len(path) - 1; k >= 0; k-- {
		if path[k] != "" {
			return k
		}
	}
	return 0
}

// zoneKeys are the keys of the zones a path passes through, the outermost
// first. A level the path leaves empty is skipped, so the zone below it sits
// directly in the one above.
func (p *placer) zoneKeys(path []string) (keys, titles []string) {
	var parts []string
	for i, v := range path {
		if v == "" {
			continue
		}
		title := p.levels[i] + ": " + v
		parts = append(parts, title)
		keys = append(keys, strings.Join(parts, " / "))
		titles = append(titles, title)
	}
	return keys, titles
}

// farSide reads the name and the stand-in of the far side of a socket from the
// labels of its gear, the current keys first.
func farSide(labels map[string]string) (name, playedBy string) {
	name = labels[FarSideNameKey]
	if name == "" {
		name = labels[deprecatedPeerKey]
	}
	playedBy = labels[FarSidePlayedByKey]
	if playedBy == "" {
		playedBy = labels[deprecatedPeerPlayedByKey]
	}
	return name, playedBy
}

// deprecatedLabels reports the old spellings an I/O gear still uses.
func deprecatedLabels(gear string, labels map[string]string) []string {
	var out []string
	for _, kv := range [][2]string{{deprecatedPeerKey, FarSideNameKey}, {deprecatedPeerPlayedByKey, FarSidePlayedByKey}} {
		old, cur := kv[0], kv[1]
		if _, ok := labels[old]; !ok {
			continue
		}
		if _, both := labels[cur]; both {
			out = append(out, fmt.Sprintf("gear %q: label %s is deprecated and %s wins over it", gear, old, cur))
		} else {
			out = append(out, fmt.Sprintf("gear %q: label %s is deprecated, use %s", gear, old, cur))
		}
	}
	return out
}
