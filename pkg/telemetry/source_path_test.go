// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package telemetry

import "testing"

// A log names its source from the root of its module, with no version: the
// version in a module cache path is what go.mod requires, not what was built.
func TestSourcePathIsFromTheModuleRoot(t *testing.T) {
	for in, want := range map[string]string{
		"github.com/jaab-tech/fluxrig@v0.18.0/pkg/tapstore/writer.go":      "pkg/tapstore/writer.go",
		"github.com/jaab-tech/fluxrig-ent@v0.3.0/pkg/studio/traffic.go":    "pkg/studio/traffic.go",
		"/build/src/fluxrig/pkg/mixer/app.go":                              "pkg/mixer/app.go",
		"/src/fluxrig-ent/cmd/fluxrig-mixer-ent/main.go":                   "cmd/fluxrig-mixer-ent/main.go",
		"/root/go/pkg/mod/github.com/jaab-tech/fluxrig@v0.19.0/pkg/x/y.go": "pkg/x/y.go",
		"/usr/local/go/src/net/http/server.go":                             "/usr/local/go/src/net/http/server.go",
	} {
		if got := sourcePath(in); got != want {
			t.Errorf("sourcePath(%q) = %q, want %q", in, got, want)
		}
	}
}
