// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package commands

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

const calmTestScenario = `
meta:
  name: Test Switch
  version: 1.0.0
racks:
  - name: rack-a
gears:
  - name: src
    type: bento
    deploy: rack-a
wires:
  - from: src.out
    to: ghost.in
`

// runCalm runs the command in process and returns what it wrote, and what it
// reported.
func runCalm(t *testing.T, args ...string) (string, string, error) {
	t.Helper()
	var out, errOut bytes.Buffer
	scenarioCalmCmd.SetOut(&out)
	scenarioCalmCmd.SetErr(&errOut)
	for _, name := range []string{"out", "stdout"} {
		require.NoError(t, scenarioCalmCmd.Flags().Set(name, scenarioCalmCmd.Flags().Lookup(name).DefValue))
	}
	require.NoError(t, scenarioCalmCmd.ParseFlags(args))
	err := scenarioCalmCmd.RunE(scenarioCalmCmd, scenarioCalmCmd.Flags().Args())
	return out.String(), errOut.String(), err
}

func writeScenario(t *testing.T) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "switch.yaml")
	require.NoError(t, os.WriteFile(p, []byte(calmTestScenario), 0o600))
	return p
}

// The command writes one architecture file named after the scenario file, says
// how big it is, and reports the irregularity it found.
func TestScenarioCalmWritesTheArchitecture(t *testing.T) {
	in := writeScenario(t)
	outDir := filepath.Join(t.TempDir(), "calm")
	stdout, stderr, err := runCalm(t, "--out", outDir, in)
	require.NoError(t, err)
	target := filepath.Join(outDir, "switch.architecture.json")
	require.Contains(t, stdout, target)
	require.Contains(t, stderr, "ghost", "a wire to a gear no one defines is reported")

	raw, err := os.ReadFile(target)
	require.NoError(t, err)
	var doc struct {
		Schema string           `json:"$schema"`
		Name   string           `json:"name"`
		Nodes  []map[string]any `json:"nodes"`
	}
	require.NoError(t, json.Unmarshal(raw, &doc))
	require.Equal(t, "https://calm.finos.org/release/1.4/meta/calm.json", doc.Schema)
	require.Equal(t, "Test Switch", doc.Name)
	require.NotEmpty(t, doc.Nodes)
}

func TestScenarioCalmCanWriteToStandardOutput(t *testing.T) {
	stdout, _, err := runCalm(t, "--stdout", writeScenario(t))
	require.NoError(t, err)
	require.True(t, json.Valid([]byte(stdout)), stdout)
}

func TestScenarioCalmRefusesAMissingFile(t *testing.T) {
	_, _, err := runCalm(t, filepath.Join(t.TempDir(), "nope.yaml"))
	require.Error(t, err)
}

// The command reads a spec from the file the codec names, relative to the
// scenario, says where it is published when it is told, and notes one it cannot
// read.
func TestScenarioCalmNamesTheMessageSpecification(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "net.yaml"), []byte("spec: { id: net, version: 1.2.0 }\n"), 0o600))
	in := filepath.Join(dir, "s.yaml")
	require.NoError(t, os.WriteFile(in, []byte(`
meta: { name: S, version: 1.0.0 }
racks: [{ name: r }]
gears:
  - { name: a, type: io_iso8583, deploy: r, config: { mode: server, bind: ":1" } }
  - { name: ac, type: codec_iso8583, deploy: r, config: { spec_path: net.yaml } }
  - { name: b, type: io_iso8583, deploy: r, config: { mode: server, bind: ":2" } }
  - { name: bc, type: codec_iso8583, deploy: r, config: { spec_path: "gone:v1" } }
wires:
  - { from: a.out, to: ac.in }
  - { from: b.out, to: bc.in }
`), 0o600))
	require.NoError(t, scenarioCalmCmd.Flags().Set("spec-base-url", ""))
	stdout, stderr, err := runCalm(t, "--stdout", "--spec-base-url", "https://specs.example.com/v1", in)
	require.NoError(t, err)
	require.Contains(t, stdout, `"url": "https://specs.example.com/v1/net.yaml"`)
	require.Contains(t, stdout, `"definition-url": "https://fluxrig.org/schemas/calm/iso8583-tcp.json"`)
	require.Contains(t, stderr, `"gone:v1" is not in the document`)

	_, _, err = runCalm(t, "--stdout", "--spec-base-url", "specs.example.com", in)
	require.ErrorContains(t, err, "--spec-base-url")
	require.NoError(t, scenarioCalmCmd.Flags().Set("spec-base-url", ""))
}
