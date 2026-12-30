// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package codec

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
)

// partSpec gives DE 3 and DE 48 positional parts with aliases, and DE 2 parts
// too, on a field that is sensitive.
const partSpec = `
spec:
  id: parts
  name: Parts
  version: "1.0.0"
  protocol: iso8583
  wire:
    source: "moov:spec87ascii"
    fields:
      2:
        subfields:
          layout: positional
          parts:
            - { from: 1, to: 6 }
            - { from: 7, to: 16 }
      3:
        padding: { type: Left, pad: "0" }
        subfields:
          layout: positional
          parts:
            - { from: 1, to: 2 }
            - { from: 3, to: 4 }
            - { from: 5, to: 6 }
      11: { padding: { type: Left, pad: "0" } }
      48:
        subfields:
          layout: positional
          parts:
            - { from: 1, to: 1 }
            - { from: 2, to: 5 }
  messages:
    catalog:
      "0200": { name: "Financial Request", flow: request, pairs_with: "0210" }
      "0210": { name: "Financial Response", flow: response, pairs_with: "0200" }
  fields:
    2:
      alias: pan
      sensitivity: pan
      subfields:
        layout: positional
        parts:
          - { name: BIN, alias: pan_bin }
          - { name: Rest, alias: pan_rest }
    3:
      alias: proc_code
      subfields:
        layout: positional
        parts:
          - { name: Transaction type, alias: txn_type }
          - { name: Account type, from }
          - { name: Account type, to, alias: to_account }
    11: { alias: stan }
    48:
      alias: trigger
      subfields:
        layout: positional
        parts:
          - { name: Severity, alias: severity }
          - { name: Reference, alias: ref }
`

func partGear(t *testing.T, direction string) *Gear {
	t.Helper()
	path := filepath.Join(t.TempDir(), "parts.yaml")
	require.NoError(t, os.WriteFile(path, []byte(partSpec), 0o600))
	g := &Gear{}
	ctx := &mockGearContext{config: map[string]any{"spec_path": path, "direction": direction, "on_error": "kill"}, logger: slog.Default()}
	require.NoError(t, g.Init(ctx))
	return g
}

// A decoded message carries each part of a positional field under the alias
// the spec gives it, so a mapping or a responder rule can read the part. A
// part with no alias, and every part of a sensitive field, get no key.
func TestDecodeStoresPositionalPartsUnderTheirAliases(t *testing.T) {
	enc, dec := partGear(t, "encode"), partGear(t, "decode")
	m := fluxmsg.New()
	m.Metadata["iso8583.mti"] = "0200"
	m.Data["pan"] = "4111111111111111"
	m.Data["proc_code"] = "260010"
	m.Data["stan"] = "000001"
	m.Data["trigger"] = "3ABCD"
	wire, err := enc.Process(context.Background(), m)
	require.NoError(t, err)

	in := fluxmsg.New()
	in.RawPayload = wire.RawPayload
	out, err := dec.Process(context.Background(), in)
	require.NoError(t, err)

	for alias, want := range map[string]string{"txn_type": "26", "to_account": "10", "severity": "3", "ref": "ABCD"} {
		got, ok := out.Get(alias)
		require.True(t, ok, "part alias %s is missing", alias)
		require.Equal(t, want, got, "part alias %s", alias)
	}
	// The whole values stay where they were.
	got, _ := out.Get("iso8583.field.3")
	require.Equal(t, "260010", got)
	got, _ = out.Get("trigger")
	require.Equal(t, "3ABCD", got)
	// A sensitive field adds no key for its parts.
	for _, alias := range []string{"pan_bin", "pan_rest"} {
		_, ok := out.Get(alias)
		require.False(t, ok, "the part %s of a PAN got a key of its own", alias)
	}
}
