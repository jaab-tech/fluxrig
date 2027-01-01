// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package config

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// ratio loads content as a Rack and as a Mixer, which must agree.
func ratio(t *testing.T, content string) (float64, error) {
	t.Helper()
	path := writeTempTOML(t, content)
	rack, errRack := LoadRack(path)
	mixer, errMixer := LoadMixer(path)
	require.Equal(t, errRack == nil, errMixer == nil, "rack: %v, mixer: %v", errRack, errMixer)
	if errRack != nil {
		return 0, errRack
	}
	require.Equal(t, rack.Telemetry.TraceSampleRatio, mixer.Telemetry.TraceSampleRatio)
	return rack.Telemetry.TraceSampleRatio, nil
}

func TestTraceSampleRatio(t *testing.T) {
	for content, want := range map[string]float64{
		"":                                       1,
		"[telemetry]\ntrace_sample_ratio = 1":    1,
		"[telemetry]\ntrace_sample_ratio = 0":    0,
		"[telemetry]\ntrace_sample_ratio = 0.05": 0.05,
	} {
		got, err := ratio(t, content)
		require.NoError(t, err, content)
		require.InDelta(t, want, got, 0, content)
	}
	for _, bad := range []string{"10", "1.01", "-0.1", "nan", "inf", `"a tenth"`} {
		_, err := ratio(t, "[telemetry]\ntrace_sample_ratio = "+bad)
		require.ErrorContains(t, err, "trace_sample_ratio", bad)
	}

	t.Setenv("FLUXRIG_TELEMETRY_TRACE_SAMPLE_RATIO", "0.1")
	got, err := ratio(t, "[telemetry]\ntrace_sample_ratio = 0.5")
	require.NoError(t, err)
	require.InDelta(t, 0.1, got, 0)
}
