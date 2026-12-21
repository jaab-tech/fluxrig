// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package topology

import (
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/sdk"
)

func noManifests(string) (sdk.Manifest, bool) { return sdk.Manifest{}, false }

func build(t *testing.T, doc string) *Model {
	t.Helper()
	sc, notes, err := ParseScenario([]byte(doc))
	require.NoError(t, err)
	require.Empty(t, notes)
	return Build(sc, noManifests)
}

// zonePathOf is the path of the zone that holds a Rack, "" for none.
func zonePathOf(m *Model, rack string) string {
	for _, c := range m.Containers {
		if c.Title == rack {
			return pathOfZone(m, c.Zone)
		}
	}
	return "no such rack"
}

func pathOfZone(m *Model, id string) string {
	for _, z := range m.Zones {
		if z.ID == id {
			return z.Path
		}
	}
	return ""
}

func externalOf(m *Model, gear string) ExtNode {
	for _, e := range m.Externals {
		if e.Gear == gear {
			return e
		}
	}
	return ExtNode{}
}

func hasProblem(m *Model, parts ...string) bool {
	return slices.ContainsFunc(m.Problems, func(p string) bool {
		for _, part := range parts {
			if !strings.Contains(p, part) {
				return false
			}
		}
		return true
	})
}

// Without meta.placement the one level is region, as it always was.
func TestPlacementDefaultsToRegion(t *testing.T) {
	m := build(t, `
meta: {name: s, version: "1"}
racks:
  - {name: r1, labels: {region: east, zone: a}}
  - {name: r2}
`)
	require.Equal(t, "region: east", zonePathOf(m, "r1"), "zone is not a level unless placement names it")
	require.Equal(t, "", zonePathOf(m, "r2"))
	require.Len(t, m.Zones, 1)
	require.Empty(t, m.Problems)
}

func TestPlacementNestsEveryLevel(t *testing.T) {
	m := build(t, `
meta: {name: s, version: "1", placement: [country, site, building, hall]}
racks:
  - {name: r1, labels: {country: uy, site: north, building: b1, hall: h1}}
  - {name: r2, labels: {country: uy, site: north}}
`)
	require.Equal(t, "country: uy / site: north / building: b1 / hall: h1", zonePathOf(m, "r1"))
	require.Equal(t, "country: uy / site: north", zonePathOf(m, "r2"))
	require.Len(t, m.Zones, 4, "the two Racks share their country and site")
	parents := map[string]string{}
	for _, z := range m.Zones {
		parents[z.Title] = pathOfZone(m, z.Parent)
	}
	require.Equal(t, "country: uy / site: north / building: b1", parents["hall: h1"])
	require.Equal(t, "", parents["country: uy"])
}

// A hall is identified by its whole path: h1 in two sites is two halls.
func TestPlacementSameValueUnderTwoParentsIsTwoZones(t *testing.T) {
	m := build(t, `
meta: {name: s, version: "1", placement: [site, hall]}
racks:
  - {name: r1, labels: {site: north, hall: h1}}
  - {name: r2, labels: {site: south, hall: h1}}
`)
	require.Equal(t, "site: north / hall: h1", zonePathOf(m, "r1"))
	require.Equal(t, "site: south / hall: h1", zonePathOf(m, "r2"))
	require.Len(t, m.Zones, 4)
}

func TestPlacementCompletesAnUnambiguousPath(t *testing.T) {
	m := build(t, `
meta: {name: s, version: "1", placement: [site, hall]}
racks:
  - {name: r1, labels: {site: north, hall: h1}}
  - {name: r2, labels: {hall: h1}}
`)
	require.Equal(t, "site: north / hall: h1", zonePathOf(m, "r2"), "the only site that holds h1")
	require.Len(t, m.Zones, 2)
	require.Empty(t, m.Problems)
}

func TestPlacementRefusesAnAmbiguousPath(t *testing.T) {
	m := build(t, `
meta: {name: s, version: "1", placement: [site, hall]}
racks:
  - {name: r1, labels: {site: north, hall: h1}}
  - {name: r2, labels: {site: south, hall: h1}}
  - {name: r3, labels: {hall: h1}}
`)
	require.Equal(t, "", zonePathOf(m, "r3"))
	require.True(t, hasProblem(m, `rack "r3"`, `hall "h1"`, "more than one site", "north, south"), m.Problems)
}

// A hall that no declaration puts in a site is drawn on its own.
func TestPlacementKeepsALevelNoOneEncloses(t *testing.T) {
	m := build(t, `
meta: {name: s, version: "1", placement: [site, hall]}
racks:
  - {name: r1, labels: {hall: h1}}
  - {name: r2, labels: {hall: h1}}
`)
	require.Equal(t, "hall: h1", zonePathOf(m, "r1"))
	require.Equal(t, "hall: h1", zonePathOf(m, "r2"))
	require.Len(t, m.Zones, 1)
	require.Empty(t, m.Problems)
}

// A gap in the middle is filled the same way, through as many steps as needed.
func TestPlacementFillsAGap(t *testing.T) {
	m := build(t, `
meta: {name: s, version: "1", placement: [site, building, hall]}
racks:
  - {name: r1, labels: {building: b1, hall: h1}}
  - {name: r2, labels: {site: north, building: b1}}
  - {name: r3, labels: {hall: h1}}
`)
	require.Equal(t, "site: north / building: b1 / hall: h1", zonePathOf(m, "r1"))
	require.Equal(t, "site: north / building: b1 / hall: h1", zonePathOf(m, "r3"), "h1 gives b1, and b1 gives north")
	require.Empty(t, m.Problems)
}

const farSideScenario = `
meta: {name: s, version: "1", placement: [site, hall]}
racks:
  - {name: r1, labels: {site: north, hall: h1}}
  - {name: r2, labels: {site: south, hall: h2}}
gears:
  - name: scheme
    type: io_iso8583
    deploy: r1
    config: {mode: client, connect: "scheme.example:8583"}
    labels: {name: Card scheme, played_by: simulator, hall: h2, pci: "true"}
  - name: terminals
    type: io_iso8583
    deploy: r1
    config: {mode: server, bind: ":8583"}
`

func TestFarSideIsPlacedByTheLabelsOfItsGear(t *testing.T) {
	m := build(t, farSideScenario)
	scheme := externalOf(m, "scheme")
	require.Equal(t, "Card scheme", scheme.Title)
	require.Contains(t, scheme.Desc, "simulator")
	require.Equal(t, "site: south / hall: h2", pathOfZone(m, scheme.Zone), "its labels, not the Rack of its gear")
	require.Equal(t, []string{"pci"}, m.Gears["scheme"].Tags, "far side labels are not tags of the gear")

	terminals := externalOf(m, "terminals")
	require.Equal(t, "", terminals.Zone, "no labels, no zone: nothing is taken from the Rack")
	require.Equal(t, "External clients (:8583)", terminals.Title)
	require.Empty(t, m.Problems)
}

func TestFarSideCannotOpenAZone(t *testing.T) {
	m := build(t, strings.Replace(farSideScenario, "hall: h2, pci", "hall: h9, pci", 1))
	require.Equal(t, "", externalOf(m, "scheme").Zone)
	require.True(t, hasProblem(m, `gear "scheme"`, "hall: h9", "matches no Rack"), m.Problems)
	require.Len(t, m.Zones, 4)
}

func TestDeprecatedPeerLabels(t *testing.T) {
	old := strings.Replace(farSideScenario, "name: Card scheme, played_by: simulator", "peer: Card scheme, peer_played_by: simulator", 1)
	m := build(t, old)
	require.Equal(t, "Card scheme", externalOf(m, "scheme").Title)
	require.True(t, hasProblem(m, "label peer is deprecated, use name"), m.Problems)
	require.True(t, hasProblem(m, "label peer_played_by is deprecated, use played_by"), m.Problems)

	both := strings.Replace(farSideScenario, "name: Card scheme,", "name: Card scheme, peer: Old name,", 1)
	m = build(t, both)
	require.Equal(t, "Card scheme", externalOf(m, "scheme").Title)
	require.True(t, hasProblem(m, "label peer is deprecated and name wins over it"), m.Problems)
}

func TestMixerPlacement(t *testing.T) {
	const racks = `
racks:
  - {name: r1, labels: {site: north, hall: h1}}
`
	m := build(t, `
meta: {name: s, version: "1", placement: [site, hall], mixer: {labels: {hall: h1}}}`+racks)
	require.Equal(t, "site: north / hall: h1", pathOfZone(m, m.MixerZone))

	m = build(t, `
meta: {name: s, version: "1", placement: [site, hall], mixer_region: north}`+racks)
	require.Equal(t, "site: north", pathOfZone(m, m.MixerZone), "mixer_region names the outermost level")

	m = build(t, `
meta: {name: s, version: "1", placement: [site, hall], mixer_region: south, mixer: {labels: {hall: h1}}}`+racks)
	require.Equal(t, "site: north / hall: h1", pathOfZone(m, m.MixerZone))
	require.True(t, hasProblem(m, "meta.mixer wins"), m.Problems)

	m = build(t, `
meta: {name: s, version: "1", placement: [site, hall], mixer: {labels: {site: west}}}`+racks)
	require.Equal(t, "", m.MixerZone)
	require.True(t, hasProblem(m, "meta.mixer", "site: west", "matches no Rack"), m.Problems)
}

func TestPlacementLevelsAreChecked(t *testing.T) {
	m := build(t, `
meta: {name: s, version: "1", placement: [site, "", site]}
racks:
  - {name: r1, labels: {site: north}}
`)
	require.Equal(t, "site: north", zonePathOf(m, "r1"))
	require.True(t, hasProblem(m, "empty level"), m.Problems)
	require.True(t, hasProblem(m, `names "site" twice`), m.Problems)
}
