// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package registry

import (
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

const tappedScenario = `meta: {version: "1.0", name: tapped}
gears:
  - name: enc
    type: codec_iso8583
    taps:
      out:
        keep: 24h
`

// A gear can declare taps on its ports, and the keep of each is required.
func TestScenarioTapsAreParsedAndTheirKeepRequired(t *testing.T) {
	var s Scenario
	if err := yaml.Unmarshal([]byte(tappedScenario), &s); err != nil {
		t.Fatal(err)
	}
	if err := s.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	if got := s.Gears[0].Taps["out"].KeepDuration(); got != 24*time.Hour {
		t.Fatalf("keep %s, want 24h", got)
	}
	for _, keep := range []string{"", "0s", "-1h", "forever"} {
		s.Gears[0].Taps["out"] = &GearTap{Keep: keep}
		if err := s.Validate(); err == nil || !strings.Contains(err.Error(), "taps.out.keep") {
			t.Fatalf("keep %q: %v, want a taps.out.keep error", keep, err)
		}
	}
	s.Gears[0].Taps = map[string]*GearTap{"out": nil}
	if err := s.Validate(); err == nil || !strings.Contains(err.Error(), "needs a keep") {
		t.Fatalf("a tap without settings: %v, want a keep error", err)
	}
	s.Gears[0].Taps = map[string]*GearTap{"Out.x": {Keep: "1h"}}
	if err := s.Validate(); err == nil || !strings.Contains(err.Error(), "invalid tap port name") {
		t.Fatalf("a bad port name: %v, want a name error", err)
	}
}

// A gear that declares its ports can be tapped on those ports, and on in and
// out. A gear that declares none can be tapped on any port.
func TestScenarioTapsOnDeclaredPorts(t *testing.T) {
	s := Scenario{Meta: tappedMeta(t), Gears: []GearSpec{{
		Name: "router", Type: "bento",
		Config: map[string]any{"ports": map[string]any{"inputs": []any{"in"}, "outputs": []any{"approved", "declined"}}},
	}}}
	for port, ok := range map[string]bool{"in": true, "out": true, "approved": true, "declined": true, "other": false} {
		s.Gears[0].Taps = map[string]*GearTap{port: {Keep: "1h"}}
		err := s.Validate()
		if ok && err != nil {
			t.Fatalf("port %s: %v", port, err)
		}
		if !ok && (err == nil || !strings.Contains(err.Error(), "does not declare")) {
			t.Fatalf("port %s: %v, want a refusal", port, err)
		}
	}
	s.Gears[0].Config = nil
	s.Gears[0].Taps = map[string]*GearTap{"anything": {Keep: "1h"}}
	if err := s.Validate(); err != nil {
		t.Fatalf("a gear without declared ports: %v", err)
	}
}

func tappedMeta(t *testing.T) ScenarioMeta {
	t.Helper()
	var s Scenario
	if err := yaml.Unmarshal([]byte(tappedScenario), &s); err != nil {
		t.Fatal(err)
	}
	return s.Meta
}

// The Mixer refuses a tap it cannot store as the scenario says.
func TestCheckTapsAgainstTheMixer(t *testing.T) {
	var s Scenario
	if err := yaml.Unmarshal([]byte(tappedScenario), &s); err != nil {
		t.Fatal(err)
	}
	ok := TapLimits{Enabled: true, MaxKeep: 24 * time.Hour}
	if err := s.CheckTaps(ok); err != nil {
		t.Fatalf("within the limits: %v", err)
	}
	for name, c := range map[string]struct {
		limits TapLimits
		clear  bool
		want   string
	}{
		"store off": {TapLimits{MaxKeep: 24 * time.Hour}, false, "tap.store.enabled"},
		"keep long": {TapLimits{Enabled: true, MaxKeep: time.Hour}, false, "tap.store.max_keep"},
		"clear":     {ok, true, "tap.store.keep_clear"},
	} {
		s.Gears[0].Taps["out"].Clear = c.clear
		if err := s.CheckTaps(c.limits); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Fatalf("%s: %v, want %s", name, err, c.want)
		}
	}
	s.Gears[0].Taps["out"].Clear = true
	if err := s.CheckTaps(TapLimits{Enabled: true, MaxKeep: 24 * time.Hour, KeepClear: true}); err != nil {
		t.Fatalf("clear allowed: %v", err)
	}
}
