// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package controls

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/xeipuuv/gojsonschema"

	"github.com/jaab-tech/fluxrig/pkg/viz/calm"
)

var at = time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)

func evaluate(s State) map[string]calm.Evaluation {
	out := map[string]calm.Evaluation{}
	for _, ev := range Evaluate(s, "/api/v1/scenarios/x/v1.0.0/calm", "mixer", "v0", at) {
		out[ev.Data.Control.ControlID] = ev
	}
	return out
}

func causes(ev calm.Evaluation) map[string]string {
	out := map[string]string{}
	for _, f := range ev.Data.Findings {
		out[f.Check] = f.Cause
	}
	return out
}

var sinks = []string{SinkNone, SinkLocal, SinkS3, SinkNATS, SinkOTLP}

// Each control of the mapping is on the Mixer once, and has an evaluation
// unless the operator is responsible for it.
func TestAControlIsEvaluatedOrOfTheOperator(t *testing.T) {
	for _, sink := range sinks {
		onNode := ForMixer(sink)
		require.Len(t, onNode, 14, sink)
		evs := evaluate(State{Sink: sink, Seals: 1})
		for key, c := range onNode {
			cfg := c.Requirements[0].Config
			ev, evaluated := evs[cfg.ControlID]
			require.Equal(t, cfg.Responsibility == byFluxrig, evaluated, "%s with sink %s", cfg.ControlID, sink)
			if evaluated {
				require.Equal(t, key, ev.Data.Control.UniqueID)
			}
		}
	}
}

// A sink decides what is in scope: with no bucket there is no bucket to close,
// and a host that is checked at the start is a met control.
func TestTheSinkDecidesWhatIsInScope(t *testing.T) {
	local := evaluate(State{Sink: SinkLocal, Seals: 1})
	require.Equal(t, calm.StatusNotApplicable, local["CCC.Logging.CN05"].Data.Status)
	require.Equal(t, calm.StatusNotApplicable, local["CCC.Logging.CN08"].Data.Status)
	require.Equal(t, calm.StatusNotMet, local["CCC.Logging.CN03"].Data.Status)
	require.Equal(t, "the sink is local", causes(local["CCC.Core.CN09"])["external-copy"])

	s3 := evaluate(State{Sink: SinkS3, Seals: 1, SinkChecked: true})
	require.Equal(t, calm.StatusMet, s3["CCC.Logging.CN08"].Data.Status)
	require.NotContains(t, s3, "CCC.Logging.CN03")
	require.NotContains(t, s3, "CCC.Logging.CN05")
	require.NotContains(t, causes(s3["CCC.Core.CN09"]), "sink-head")
	require.Contains(t, causes(evaluate(State{Sink: SinkS3, Seals: 1})["CCC.Core.CN09"]), "sink-head")
}

// A trail that does not verify is a finding with its cause. One that verifies
// is a check that passed, on a control that is still not met.
func TestTheChainIsACheckOfTheIntegrityControl(t *testing.T) {
	ok := evaluate(State{Sink: SinkNone, Seals: 2})["CCC.Core.CN09"]
	require.Equal(t, calm.StatusNotMet, ok.Data.Status)
	require.NotContains(t, causes(ok), "integrity")
	require.Equal(t, "integrity", ok.Data.Passed[0].Check)

	broken := evaluate(State{Sink: SinkNone, ChainError: "seal 3: bad signature"})["CCC.Core.CN09"]
	require.Equal(t, "seal 3: bad signature", causes(broken)["integrity"])
	empty := evaluate(State{Sink: SinkNone})["CCC.Core.CN09"]
	require.Equal(t, "nothing is sealed yet", causes(empty)["integrity"])
}

// A control that is met in part says what holds, so that a reader can tell it
// from one that nothing covers.
func TestAControlMetInPartSaysWhatHolds(t *testing.T) {
	evs := evaluate(State{Sink: SinkNone, Seals: 1})
	for _, id := range []string{"CCC.Logging.CN01", "CCC.Logging.CN02", "CCC.Logging.CN06", "CCC.Logging.CN07", "CCC.Logging.CN09", "CCC.Core.CN04", "CCC.Core.CN09"} {
		require.Equal(t, calm.StatusNotMet, evs[id].Data.Status, id)
		require.NotEmpty(t, evs[id].Data.Passed, id)
	}
	for _, id := range []string{"CCC.Logging.CN04", "CCC.Core.CN16"} {
		require.Equal(t, calm.StatusNotMet, evs[id].Data.Status, id)
		require.Empty(t, evs[id].Data.Passed, id)
	}
}

// Each evaluation follows the CALM standard, and each config the requirement
// that it names. The standard refers to the decorator of CALM 1.3, which has
// the same content in the vendored 1.4 for the properties used here.
func TestEvaluationsFollowTheStandard(t *testing.T) {
	const testdata = "../../viz/calm/testdata"
	sl := gojsonschema.NewSchemaLoader()
	sl.Draft = gojsonschema.Draft7
	sl.AutoDetect = false
	base, err := os.ReadFile(filepath.Join(testdata, "calm-1.4", "decorators.json"))
	require.NoError(t, err)
	require.NoError(t, sl.AddSchema("https://calm.finos.org/release/1.3/meta/decorators.json", gojsonschema.NewBytesLoader(without(t, base, "$id"))))
	raw, err := os.ReadFile(filepath.Join(testdata, "control-evaluation-1.0", "control-evaluation.decorator.standard.json"))
	require.NoError(t, err)
	standard, err := sl.Compile(gojsonschema.NewBytesLoader(raw))
	require.NoError(t, err)

	def, err := calm.Definitions.ReadFile("definitions/ccc-control.json")
	require.NoError(t, err)
	rl := gojsonschema.NewSchemaLoader()
	rl.Draft = gojsonschema.Draft7
	rl.AutoDetect = false
	requirement, err := rl.Compile(gojsonschema.NewBytesLoader(def))
	require.NoError(t, err)

	valid := func(schema *gojsonschema.Schema, v any) []gojsonschema.ResultError {
		doc, merr := json.Marshal(v)
		require.NoError(t, merr)
		res, verr := schema.Validate(gojsonschema.NewBytesLoader(doc))
		require.NoError(t, verr)
		return res.Errors()
	}
	for _, sink := range sinks {
		for id, ev := range evaluate(State{Sink: sink}) {
			require.Empty(t, valid(standard, ev), "%s with sink %s", id, sink)
		}
		for key, c := range ForMixer(sink) {
			require.Regexp(t, "^[a-zA-Z0-9-]+$", key)
			require.Empty(t, valid(requirement, c.Requirements[0].Config), key)
		}
	}
	// The standard is not a rubber stamp: not-met needs a finding.
	bad := evaluate(State{Sink: SinkNone})["CCC.Core.CN16"]
	bad.Data.Findings = nil
	require.NotEmpty(t, valid(standard, bad))
}

func without(t *testing.T, raw []byte, key string) []byte {
	t.Helper()
	var doc map[string]any
	require.NoError(t, json.Unmarshal(raw, &doc))
	delete(doc, key)
	out, err := json.Marshal(doc)
	require.NoError(t, err)
	return out
}
