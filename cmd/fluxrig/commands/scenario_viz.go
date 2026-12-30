// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package commands

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/spf13/cobra"
	"gopkg.in/yaml.v3"

	"github.com/jaab-tech/fluxrig/pkg/gears"
	"github.com/jaab-tech/fluxrig/pkg/registry"
	"github.com/jaab-tech/fluxrig/pkg/sdk"
	"github.com/jaab-tech/fluxrig/pkg/utils/path"
	"github.com/jaab-tech/fluxrig/pkg/viz/likec4"
	"github.com/jaab-tech/fluxrig/pkg/viz/topology"
)

var scenarioVizCmd = &cobra.Command{
	Use:   "viz <scenario-file>",
	Short: "Generate an interactive architecture model (LikeC4) from a scenario",
	Long: `Generates a LikeC4 model (scenario.likec4) from a scenario YAML file, for
interactive drill-down visualization and topology validation.

The output is plain text; view it with the likec4 CLI (dev-time tooling):

  npx likec4 start <output-dir>

Broken wiring is rendered, not hidden: wires that reference undefined gears
appear as red placeholder elements, and every irregularity is reported.`,
	Args: cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		outDir, _ := cmd.Flags().GetString("out")

		safePath, content, sc, parseNotes, err := loadScenarioForViz(cmd, args[0])
		if err != nil {
			return err
		}

		out, problems, err := likec4.Generate(sc, &likec4.Source{
			Name: filepath.Base(safePath),
			YAML: content,
		}, gearManifests())
		if err != nil {
			return err
		}
		problems = append(parseNotes, problems...)

		if err := os.MkdirAll(outDir, 0o755); err != nil {
			return fmt.Errorf("failed to create output dir: %w", err)
		}
		target := filepath.Join(outDir, "scenario.likec4")
		if err := os.WriteFile(target, []byte(out), 0o644); err != nil {
			return fmt.Errorf("failed to write model: %w", err)
		}

		fmt.Printf("Generated %s (%d gears, %d wires)\n", target, len(sc.Gears), len(sc.Wires))
		for _, p := range problems {
			_, _ = fmt.Fprintf(cmd.ErrOrStderr(), "note: %s\n", p)
		}
		return nil
	},
}

// loadScenarioForViz reads a scenario file and parses it leniently, so
// scenarios written for any fluxrig version (or broken ones) can still be
// reviewed, and warns on stderr when the strict check of the runtime would
// refuse it: visualizing a broken scenario is how you find what is broken.
func loadScenarioForViz(cmd *cobra.Command, arg string) (string, []byte, *topology.Scenario, []string, error) {
	safePath, err := path.Sanitize(arg)
	if err != nil {
		return "", nil, nil, nil, fmt.Errorf("invalid file path: %w", err)
	}
	content, err := os.ReadFile(safePath)
	if err != nil {
		return "", nil, nil, nil, fmt.Errorf("failed to read file: %w", err)
	}
	sc, notes, err := topology.ParseScenario(content)
	if err != nil {
		return "", nil, nil, nil, err
	}
	var strict registry.Scenario
	if errParse := yaml.Unmarshal(content, &strict); errParse != nil {
		_, _ = fmt.Fprintf(cmd.ErrOrStderr(), "warning: strict schema parse: %v\n", errParse)
	} else if errVal := strict.Validate(); errVal != nil {
		_, _ = fmt.Fprintf(cmd.ErrOrStderr(), "warning: scenario validation: %v\n", errVal)
	}
	return safePath, content, sc, notes, nil
}

// gearManifests classifies and links gears from their manifests; a type this
// build does not know falls back to name heuristics in the generators.
func gearManifests() topology.ManifestLookup {
	factory := gears.NewFactory()
	return func(gearType string) (sdk.Manifest, bool) {
		return factory.Manifest(gearType)
	}
}

func init() {
	scenarioVizCmd.Flags().StringP("out", "o", "build/likec4", "Output directory for the generated model")
	scenarioCmd.AddCommand(scenarioVizCmd)
}
