// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/config"
	"github.com/jaab-tech/fluxrig/pkg/gears"
	"github.com/jaab-tech/fluxrig/pkg/manager"
	"github.com/jaab-tech/fluxrig/pkg/registry"
)

// validateServer is a Mixer API with the real gear catalog, a content store and
// the named Racks active.
func validateServer(t *testing.T, racks ...string) (http.Handler, *manager.DefaultManager) {
	t.Helper()
	store, err := manager.NewManager(filepath.Join(t.TempDir(), "store"))
	require.NoError(t, err)
	reg := &MockRegistry{ListFunc: func(context.Context, string) ([]*registry.Rack, error) {
		var out []*registry.Rack
		for _, name := range racks {
			out = append(out, &registry.Rack{Name: name, Status: "active"})
		}
		return out, nil
	}}
	cfg := &config.MixerConfig{API: config.ApiConfig{AuthToken: "tok"}}
	cfg.Mixer.MaxPayloadSize = 1 << 20
	s := NewServer(reg, nil, nil, &MockScenarioController{}, nil, uuid.Nil, uuid.Nil, cfg, nil, nil).WithSpecStore(store)
	s.gearFactory = gears.NewFactory()
	return s.Handler(), store
}

func check(t *testing.T, h http.Handler, doc string) ScenarioValidation {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/scenarios/validate", strings.NewReader(doc))
	req.Header.Set("Authorization", "Bearer tok")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var res ScenarioValidation
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &res))
	return res
}

// lineOf is the line, from 1, of the first line of the document that holds text.
func lineOf(t *testing.T, doc, text string) int {
	t.Helper()
	for i, l := range strings.Split(doc, "\n") {
		if strings.Contains(l, text) {
			return i + 1
		}
	}
	t.Fatalf("no line holds %q", text)
	return 0
}

const goodScenario = `meta:
  name: "My Switch"
  version: "1.2.0"
racks:
  - name: rack-a
gears:
  - name: in
    type: io_iso8583
    deploy: rack-a
    config: { mode: server, bind: ":8583" }
  - name: decode
    type: codec_iso8583
    deploy: rack-a
    config: { spec_path: "specs/x.yaml", direction: decode }
wires:
  - from: in.out
    to: decode.in
`

func TestValidateAcceptsAGoodScenarioAndSaysWhereItWouldBeFiled(t *testing.T) {
	h, store := validateServer(t, "rack-a")
	res := check(t, h, goodScenario)
	require.True(t, res.Valid, "%+v", res.Issues)
	require.Empty(t, res.Issues)
	require.Equal(t, "My_Switch", res.Name)
	require.Equal(t, "v1.2.0", res.Tag)
	// Nothing was stored.
	_, err := store.LoadScenario(context.Background(), "My_Switch", "v1.2.0")
	require.ErrorIs(t, err, manager.ErrNotFound)
}

func TestValidateNamesTheLineOfWhatIsWrong(t *testing.T) {
	h, _ := validateServer(t, "rack-a")
	for name, tc := range map[string]struct {
		change   [2]string
		severity string
		says     string
		line     string
	}{
		"yaml that does not parse":    {[2]string{"racks:\n", "racks: [\n"}, IssueError, "yaml parse error", ""},
		"a wire to no gear":           {[2]string{"to: decode.in", "to: ghost.in"}, IssueError, `"ghost" is not defined`, "from: in.out"},
		"a malformed wire end":        {[2]string{"to: decode.in", "to: decode"}, IssueError, "invalid wire target", "from: in.out"},
		"a gear name used twice":      {[2]string{"- name: decode", "- name: in"}, IssueError, "duplicate gear name", ""},
		"a deploy to no rack":         {[2]string{"type: codec_iso8583\n    deploy: rack-a", "type: codec_iso8583\n    deploy: rack-z"}, IssueError, "unknown target 'rack-z'", "- name: decode"},
		"a misspelt option":           {[2]string{"direction: decode }", "direcion: decode }"}, IssueError, "direcion", "- name: decode"},
		"a version that is not one":   {[2]string{`"1.2.0"`, `"next"`}, IssueError, "not a semantic version", "version:"},
		"no version":                  {[2]string{`  version: "1.2.0"` + "\n", ""}, IssueError, "version is required", "meta:"},
		"no name":                     {[2]string{`  name: "My Switch"` + "\n", ""}, IssueError, "declares no name", "meta:"},
		"a gear type that is unknown": {[2]string{"type: codec_iso8583", "type: codec_iso9999"}, IssueWarning, "knows no gear type", "- name: decode"},
		"a port the gear has not":     {[2]string{"to: decode.in", "to: decode.inn"}, IssueWarning, `no input port "inn"`, "from: in.out"},
		"an output used as input":     {[2]string{"from: in.out", "from: in.in"}, IssueWarning, `no output port "in"`, "from: in.in"},
		"a spec that is not stored":   {[2]string{`"specs/x.yaml"`, `"nothing:v1.0.0"`}, IssueWarning, "is not in the store", "- name: decode"},
	} {
		t.Run(name, func(t *testing.T) {
			require.Contains(t, goodScenario, tc.change[0])
			doc := strings.Replace(goodScenario, tc.change[0], tc.change[1], 1)
			res := check(t, h, doc)
			var found *ScenarioIssue
			for i := range res.Issues {
				if strings.Contains(res.Issues[i].Message, tc.says) {
					found = &res.Issues[i]
					break
				}
			}
			require.NotNil(t, found, "no issue says %q: %+v", tc.says, res.Issues)
			require.Equal(t, tc.severity, found.Severity)
			require.Equal(t, tc.severity != IssueError, res.Valid, "%+v", res.Issues)
			if tc.line != "" {
				require.Equal(t, lineOf(t, doc, tc.line), found.Line, "%+v", res.Issues)
			}
		})
	}
}

// For a name used twice, the line is the second one's.
func TestValidatePointsAtTheSecondOfADuplicate(t *testing.T) {
	h, _ := validateServer(t, "rack-a")
	doc := strings.Replace(goodScenario, "- name: decode", "- name: in", 1)
	res := check(t, h, doc)
	require.False(t, res.Valid)
	require.Equal(t, lineOf(t, doc, "type: codec_iso8583")-1, res.Issues[0].Line, "%+v", res.Issues)
}

func TestValidateWarnsOfARackThatIsNotActive(t *testing.T) {
	h, _ := validateServer(t)
	res := check(t, h, goodScenario)
	require.True(t, res.Valid)
	require.Len(t, res.Issues, 2)
	require.Equal(t, IssueWarning, res.Issues[0].Severity)
	require.Contains(t, res.Issues[0].Message, "not an active Rack")
}

func TestValidateRefusesAVersionThatNamesOtherContent(t *testing.T) {
	h, store := validateServer(t, "rack-a")
	_, _, _, err := store.ImportScenarioContent(context.Background(), []byte(goodScenario), "My_Switch", "")
	require.NoError(t, err)
	// The same bytes again are accepted, as the upload accepts them.
	require.True(t, check(t, h, goodScenario).Valid)
	res := check(t, h, "# changed\n"+goodScenario)
	require.False(t, res.Valid)
	require.Contains(t, res.Issues[0].Message, "My_Switch:v1.2.0 already names other content")
}

// The checks must not complain about what works: no example of the repository
// has an error, a port warning or an unknown type.
func TestValidateFindsNothingWrongInTheExamples(t *testing.T) {
	h, _ := validateServer(t)
	files, err := filepath.Glob("../../../examples/scenarios/*.yaml")
	require.NoError(t, err)
	require.NotEmpty(t, files)
	for _, f := range files {
		raw, errR := os.ReadFile(filepath.Clean(f))
		require.NoError(t, errR)
		for _, i := range check(t, h, string(raw)).Issues {
			require.NotEqual(t, IssueError, i.Severity, "%s line %d: %s", f, i.Line, i.Message)
			require.NotContains(t, i.Message, " port ", "%s line %d: %s", f, i.Line, i.Message)
			require.NotContains(t, i.Message, "gear type", "%s line %d: %s", f, i.Line, i.Message)
		}
	}
}

func TestValidateNeedsTheTokenAndBoundsTheDocument(t *testing.T) {
	h, _ := validateServer(t)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/scenarios/validate", strings.NewReader(goodScenario))
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	require.Equal(t, http.StatusUnauthorized, w.Code)

	req = httptest.NewRequest(http.MethodPost, "/api/v1/scenarios/validate", strings.NewReader(strings.Repeat("#", 2<<20)))
	req.Header.Set("Authorization", "Bearer tok")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	require.Equal(t, http.StatusRequestEntityTooLarge, w.Code)
}
