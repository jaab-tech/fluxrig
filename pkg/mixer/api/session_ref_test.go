// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"strings"
	"testing"
)

func TestSessionRefNamesTheSessionNotItsID(t *testing.T) {
	if got := SessionRef(context.Background()); got != "" {
		t.Errorf("SessionRef without a session = %q, want empty", got)
	}
	const id = "0123456789abcdef0123456789abcdef"
	ctx := withSession(context.Background(), session{Scope: ScopeRead}, id)
	ref := SessionRef(ctx)
	if len(ref) != sessionRefLen {
		t.Errorf("SessionRef = %q, want %d hex digits", ref, sessionRefLen)
	}
	if strings.Contains(id, ref) {
		t.Errorf("SessionRef = %q is part of the session id", ref)
	}
	if other := SessionRef(withSession(context.Background(), session{Scope: ScopeRead}, id+"x")); other == ref {
		t.Errorf("two sessions share the reference %q", ref)
	}
}
