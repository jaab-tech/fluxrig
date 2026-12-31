// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package commands

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/spf13/cobra"

	"github.com/jaab-tech/fluxrig/pkg/manager"
	"github.com/jaab-tech/fluxrig/pkg/utils/path"
	"github.com/jaab-tech/fluxrig/pkg/viz/calm"
)

var scenarioCalmCmd = &cobra.Command{
	Use:   "calm <scenario-file>",
	Short: "Generate a CALM architecture from a scenario",
	Long: `Generates a CALM architecture document (JSON) from a scenario YAML file, the
same topology that "fluxrig scenario viz" draws: Racks, the gears deployed to
them, the wires, the sockets and the Mixer.

The document is written for CALM 1.4. It uses the standard node types of CALM (a
Rack and the Mixer are systems, a gear is a service), and what is fluxrig's own
is in the metadata of each node, under "fluxrig". A gear is deployed-in its Rack.

What joins two nodes is an interface of a node: a gear has one for each port a
wire names, an I/O gear has one for its socket (role, protocol, host and port),
and the Mixer has one for its bus. A connects relationship names the interfaces
it joins, and the protocol is on the interface.

The socket of an ISO 8583 gear also names the specification of its messages: the
version and the SHA-256 of the spec that the codecs wired to the gear use. The
spec is read from the file it names, or from the local store. With
--spec-base-url the document also says where each spec can be read, and the
socket follows the interface definition ` + "`" + `iso8583-tcp.json` + "`" + `, a proposal to CALM. The
reference is appended to that address, and name:tag becomes name/tag:

  --spec-base-url https://raw.githubusercontent.com/jaab-tech/fluxrig/v0.20.3
  --spec-base-url https://mixer.example.com/api/v1/specs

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
		specBase, _ := cmd.Flags().GetString("spec-base-url")
		if specBase != "" {
			if errBase := calm.CheckSpecBase(specBase); errBase != nil {
				return fmt.Errorf("--spec-base-url: %w", errBase)
			}
		}
		storeDir, _ := cmd.Flags().GetString("store-dir")
		specs := &specReader{ctx: cmd.Context(), base: specBase, dirs: []string{"", filepath.Dir(safePath)}, storeDir: storeDir}
		arch, problems, err := calm.Generate(sc, gearManifests(), calm.WithSpecs(specs.find))
		if err != nil {
			return err
		}
		doc, err := calm.Marshal(arch)
		if err != nil {
			return err
		}
		problems = append(append(parseNotes, problems...), specs.notes...)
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

// specReader finds the message specifications of a scenario for the command: a
// file, relative to the current directory or to the scenario, or a reference to
// the local store. It notes each one it cannot read, once.
type specReader struct {
	ctx      context.Context
	base     string
	dirs     []string
	storeDir string
	notes    []string
	seen     map[string]bool
}

func (s *specReader) find(ref string) (calm.MessageSpec, bool) {
	content, err := s.read(ref)
	if err == nil {
		if spec, ok := calm.DescribeSpec(content, calm.SpecAddress(s.base, ref)); ok {
			return spec, true
		}
		err = errors.New("it declares no spec.version")
	}
	if !s.seen[ref] {
		if s.seen == nil {
			s.seen = map[string]bool{}
		}
		s.seen[ref] = true
		s.notes = append(s.notes, fmt.Sprintf("the message specification %q is not in the document: %v", ref, err))
	}
	return calm.MessageSpec{}, false
}

func (s *specReader) read(ref string) ([]byte, error) {
	if calm.IsSpecFile(ref) {
		for _, dir := range s.dirs {
			safe, err := path.Sanitize(filepath.Join(dir, ref))
			if filepath.IsAbs(ref) {
				safe, err = path.Sanitize(ref)
			}
			if err != nil {
				return nil, err
			}
			content, err := os.ReadFile(safe)
			if err == nil {
				return content, nil
			}
			if !errors.Is(err, os.ErrNotExist) {
				return nil, err
			}
		}
		return nil, errors.New("no such file")
	}
	dir := s.storeDir
	if dir == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return nil, err
		}
		dir = filepath.Join(home, ".fluxrig", "store")
	}
	// Opening a store creates it, and this command only reads.
	if _, err := os.Stat(dir); err != nil {
		return nil, fmt.Errorf("no local store at %s", dir)
	}
	mgr, err := manager.NewManager(dir)
	if err != nil {
		return nil, err
	}
	return mgr.Load(s.ctx, ref)
}

func init() {
	scenarioCalmCmd.Flags().String("spec-base-url", "", "Address the specs are published under, to name where each can be read")
	scenarioCalmCmd.Flags().StringP("out", "o", "build/calm", "Output directory for the generated architecture")
	scenarioCalmCmd.Flags().Bool("stdout", false, "Write the architecture to standard output instead of a file")
	scenarioCmd.AddCommand(scenarioCalmCmd)
}
