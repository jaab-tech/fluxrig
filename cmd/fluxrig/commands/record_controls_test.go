// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package commands

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/record/controls"
	"github.com/jaab-tech/fluxrig/pkg/viz/calm"
)

// The command prints each control with what it lacks, the ones of the operator
// apart, and writes one decorator to a file for each evaluation.
func TestRecordControlsPrintsAndWritesTheEvaluations(t *testing.T) {
	state := controls.State{Sink: controls.SinkS3, Seals: 1, SinkChecked: true}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/records/controls" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"evaluations": controls.Evaluate(state, "/calm", "mixer", "v0", time.Now()),
			"controls":    controls.ForMixer(state.Sink),
		})
	}))
	defer srv.Close()

	dir := filepath.Join(t.TempDir(), "evidence")
	cmd := &cobra.Command{RunE: runRecordControls}
	cmd.Flags().String("api-url", srv.URL, "")
	cmd.Flags().String("api-token", "", "")
	cmd.Flags().String("out", dir, "")
	var out bytes.Buffer
	cmd.SetOut(&out)
	require.NoError(t, cmd.Execute())
	require.Contains(t, out.String(), "met             CCC.Logging.CN08\n")
	require.Contains(t, out.String(), "not-met         CCC.Core.CN16\n    - ")
	require.Contains(t, out.String(), "operator        CCC.Core.CN11\n")

	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, files, len(controls.Evaluate(state, "", "", "", time.Now())))
	raw, err := os.ReadFile(filepath.Join(dir, "ccc-core-cn09.decorator.json"))
	require.NoError(t, err)
	var ev calm.Evaluation
	require.NoError(t, json.Unmarshal(raw, &ev))
	require.Equal(t, calm.EvaluationSchema, ev.Schema)
}
