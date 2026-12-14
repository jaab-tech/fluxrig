// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package commands

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/spf13/cobra"

	"github.com/jaab-tech/fluxrig/pkg/viz/calm"
)

var scenarioCalmCmd = &cobra.Command{
	Use:   "calm <scenario-file>",
	Short: "Generate a CALM architecture from a scenario",
	Long: `Generates a CALM architecture document (JSON) from a scenario YAML file, the
same topology that "fluxrig scenario viz" draws: Racks, the gears deployed to
them, the wires, the sockets and the Mixer.

It uses the standard node types of CALM (a Rack and the Mixer are systems, a gear
is a service), and what is fluxrig's own is in the metadata of each node, under
"fluxrig". A gear is deployed-in its Rack.

Broken wiring is described, not hidden: a wire that names a gear no one defines
becomes a node of kind "missing", and every irregularity is reported on stderr.`,
	Args: cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		outDir, _ := cmd.Flags().GetString("out")
		toStdout, _ := cmd.Flags().GetBool("stdout")

		safePath, _, sc, parseNotes, err := loadScenarioForViz(cmd, args[0])
		if err != nil {
			return err
		}
		arch, problems, err := calm.Generate(sc, gearManifests())
		if err != nil {
			return err
		}
		doc, err := calm.Marshal(arch)
		if err != nil {
			return err
		}
		problems = append(parseNotes, problems...)
		defer func() {
			for _, p := range problems {
				_, _ = fmt.Fprintf(cmd.ErrOrStderr(), "note: %s\n", p)
			}
		}()

		if toStdout {
			_, err = cmd.OutOrStdout().Write(doc)
			return err
		}
		if err := os.MkdirAll(outDir, 0o755); err != nil {
			return fmt.Errorf("failed to create output dir: %w", err)
		}
		base := strings.TrimSuffix(filepath.Base(safePath), filepath.Ext(safePath))
		target := filepath.Join(outDir, base+".architecture.json")
		if err := os.WriteFile(target, doc, 0o644); err != nil {
			return fmt.Errorf("failed to write architecture: %w", err)
		}
		_, _ = fmt.Fprintf(cmd.OutOrStdout(), "Generated %s (%d nodes, %d relationships)\n", target, len(arch.Nodes), len(arch.Relationships))
		return nil
	},
}

func init() {
	scenarioCalmCmd.Flags().StringP("out", "o", "build/calm", "Output directory for the generated architecture")
	scenarioCalmCmd.Flags().Bool("stdout", false, "Write the architecture to standard output instead of a file")
	scenarioCmd.AddCommand(scenarioCalmCmd)
}
