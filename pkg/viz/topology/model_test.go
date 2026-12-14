// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package topology

import "testing"

func TestSplitPortRef(t *testing.T) {
	t.Run("named port", func(t *testing.T) {
		g, p, ok := SplitPortRef("conductor-east.in_reply")
		if !ok || g != "conductor-east" || p != "in_reply" {
			t.Fatalf("got %q %q %v", g, p, ok)
		}
	})

	t.Run("rack-qualified endpoint", func(t *testing.T) {
		g, p, ok := SplitPortRef("worker-a.restore.out")
		if !ok || g != "restore" || p != "out" {
			t.Fatalf("got %q %q %v", g, p, ok)
		}
	})

	t.Run("malformed ref rejected", func(t *testing.T) {
		for _, ref := range []string{"", "noport", ".port", "gear."} {
			if _, _, ok := SplitPortRef(ref); ok {
				t.Errorf("ref %q should be rejected", ref)
			}
		}
	})
}

func TestIdentifiers(t *testing.T) {
	t.Run("id sanitization", func(t *testing.T) {
		for in, want := range map[string]string{
			"rack-east":  "rack_east",
			"3proxy":     "n3proxy",
			"a.b c":      "a_b_c",
			"":           "unnamed",
			"already_ok": "already_ok",
		} {
			if got := SanitizeID(in); got != want {
				t.Errorf("SanitizeID(%q) = %q, want %q", in, got, want)
			}
		}
	})

	t.Run("duplicate ids disambiguated", func(t *testing.T) {
		s := NewIDSet()
		a := s.Claim("gear-a")
		b := s.Claim("gear.a") // sanitizes to the same id
		if a == b {
			t.Fatalf("collision not resolved: %q vs %q", a, b)
		}
	})
}
