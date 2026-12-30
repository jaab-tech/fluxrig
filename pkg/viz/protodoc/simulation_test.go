// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package protodoc

import (
	"strings"
	"testing"

	"github.com/jaab-tech/fluxrig/pkg/gears/native/iso8583/codec/sdl"
)

const simulationSpec = `spec:
  id: sim
  name: Sim
  version: 1.0.0
  protocol: iso8583
  messages:
    catalog:
      "0200": {name: Financial Request, flow: request, pairs_with: "0210"}
  fields:
    2: {name: Primary account number, alias: pan}
    4: {name: Amount}
    11: {name: Systems trace audit number}
  x-fluxrig-simulation:
    mix:
      - use: "0200"
        weight: 100
    defaults:
      4: "$RAND(100, 20000)"
    "0200":
      2:
        choose:
          from: pan_set
          weights: {"4111": 2, "5163": 1}
      4:
        choose:
          - value: "000000000100"
            weight: 3
          - value: "000000002500"
      11:
        choose: 42
`

func renderComplete(t *testing.T, doc string) string {
	t.Helper()
	spec, err := sdl.ParseSemantic([]byte(doc))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	return HTML(spec, Options{Scope: ScopeComplete})
}

// The generator's section appears with its mix, its defaults, and each message's
// template, with the values as the reader sees them.
func TestSimulationSectionShowsMixDefaultsAndTemplates(t *testing.T) {
	page := renderComplete(t, simulationSpec)
	for _, want := range []string{
		`data-sec="simulation"`,
		"Traffic mix",
		"100.0%",
		"Defaults",
		"$RAND(100, 20000)",
		"Template 0200 Financial Request",
		"drawn from pan_set, weighted 4111 2, 5163 1",
	} {
		if !strings.Contains(page, want) {
			t.Errorf("simulation section is missing %q", want)
		}
	}
}

// A value in a shape the loader does not read is said so, not left blank.
// A choice written as a list shows each value with its weight. An entry with
// no weight counts as 1.
func TestSimulationSectionShowsAChoiceWrittenAsAList(t *testing.T) {
	page := renderComplete(t, simulationSpec)
	if !strings.Contains(page, "one of 000000000100 weight 3, 000000002500 weight 1") {
		t.Fatal("a choice written as a list does not show its values and weights")
	}
}

func TestSimulationSectionSaysWhenAShapeIsNotRead(t *testing.T) {
	page := renderComplete(t, simulationSpec)
	if !strings.Contains(page, "a shape this loader does not read") {
		t.Fatal("a choice in a shape the loader does not read printed nothing")
	}
}

// A spec that does not simulate gets no empty heading.
func TestSpecWithoutSimulationHasNoSimulationSection(t *testing.T) {
	page := renderComplete(t, strings.Split(simulationSpec, "  x-fluxrig-simulation:")[0])
	if strings.Contains(page, `data-sec="simulation"`) {
		t.Fatal("a spec with no generator section rendered an empty simulation heading")
	}
}

// The generator's section is a part of the reference, so every format carries
// it, with the same values.
func TestSimulationSectionAppearsInEveryFormat(t *testing.T) {
	spec, err := sdl.ParseSemantic([]byte(simulationSpec))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	md := Markdown(spec, Options{Scope: ScopeComplete})
	page := HTML(spec, Options{Scope: ScopeComplete})

	// Headings are written in each format's own markup.
	headings := map[string]struct{ text, md, html string }{
		"section": {"Simulation", "## Simulation", `<h2 id="simulation">Simulation</h2>`},
		"mix":     {"Traffic mix", "### Traffic mix", "Traffic mix</h3>"},
	}
	for name, h := range headings {
		if !strings.Contains(md, h.md) {
			t.Errorf("markdown is missing the %s heading %q", name, h.md)
		}
		if !strings.Contains(page, h.html) {
			t.Errorf("html is missing the %s heading %q", name, h.html)
		}
	}

	// The values are the same text in both formats.
	for _, want := range []string{
		"100.0%",
		"$RAND(100, 20000)",
		"drawn from pan_set, weighted 4111 2, 5163 1",
		"Template 0200 Financial Request",
	} {
		if !strings.Contains(md, want) {
			t.Errorf("markdown is missing %q", want)
		}
		if !strings.Contains(page, want) {
			t.Errorf("html is missing %q", want)
		}
	}
}
