// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The tap store is on by default, with the limits of its design.
func TestTapStoreDefaults(t *testing.T) {
	cfg, err := LoadMixer("")
	require.NoError(t, err)
	s := cfg.Tap.Store
	require.True(t, s.Enabled)
	require.False(t, s.KeepClear)
	require.Equal(t, "flux-tap-records", s.Stream)
	require.Equal(t, 24*time.Hour, s.KeepLimit())
	require.Equal(t, int64(1000000), s.MaxRows)
	require.Equal(t, 5*time.Second, s.Batch())
	require.Equal(t, 1000, s.MaxPage)
}

// A setting that cannot work stops the Mixer at load, and an off store is
// not checked.
func TestTapStoreRefusesBadSettings(t *testing.T) {
	for name, body := range map[string]string{
		"max_keep":       "[tap.store]\nmax_keep = \"forever\"\n",
		"max_rows":       "[tap.store]\nmax_rows = 0\n",
		"batch_interval": "[tap.store]\nbatch_interval = \"0s\"\n",
		"max_page":       "[tap.store]\nmax_page = -1\n",
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "mixer.toml")
			require.NoError(t, os.WriteFile(path, []byte(body), 0o600))
			_, err := LoadMixer(path)
			require.ErrorContains(t, err, "tap.store."+name)
		})
	}
	path := filepath.Join(t.TempDir(), "mixer.toml")
	require.NoError(t, os.WriteFile(path, []byte("[tap.store]\nenabled = false\nmax_rows = 0\n"), 0o600))
	_, err := LoadMixer(path)
	require.NoError(t, err)
}
