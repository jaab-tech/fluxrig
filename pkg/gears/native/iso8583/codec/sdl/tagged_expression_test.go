// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package sdl

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// An unquoted condition that starts with `!` is a YAML tag. It decoded to the
// empty string without an error, and the rule then applied to every message:
// the opposite of what the author wrote. The load must refuse it and say how
// to write it.
func TestAConditionThatYAMLReadsAsATagIsRefused(t *testing.T) {
	cases := map[string]struct{ body, want string }{
		"a when on a field rule": {
			body: `    2:
      name: PAN
      messages:
      - mti: "0200"
        usage: forbidden
        when: !present(39)
    39: {name: RC}
`,
			want: `quote it: when: "!present(39)"`,
		},
		"an assert on a check": {
			body: `    2: {name: PAN}
  checks:
  - mti: ["0200"]
    name: "no card without a response code"
    assert: !present(2)
`,
			want: `quote it: assert: "!present(2)"`,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, _, err := LoadSpec(writeTaggedSpec(t, tc.body))
			if err == nil {
				t.Fatal("the spec loaded clean, with a condition that reads as empty")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("the error should say how to write it.\n  want substring: %s\n  got: %v", tc.want, err)
			}
			if !strings.Contains(err.Error(), "line ") {
				t.Errorf("the error should give the line: %v", err)
			}
		})
	}
}

// The same condition, quoted, is the expression the author meant.
func TestAQuotedConditionThatStartsWithNotLoads(t *testing.T) {
	body := `    2:
      name: PAN
      messages:
      - mti: "0200"
        usage: forbidden
        when: "!present(39)"
    39: {name: RC}
`
	if _, _, err := LoadSpec(writeTaggedSpec(t, body)); err != nil {
		t.Fatalf("a quoted condition was refused: %v", err)
	}
}

func writeTaggedSpec(t *testing.T, fields string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "spec.yaml")
	if err := os.WriteFile(p, []byte(resolveWire+"  fields:\n"+fields), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}
