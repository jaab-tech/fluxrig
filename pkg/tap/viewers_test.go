// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package tap

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Two viewers of one port are counted; when one leaves, the tap stays for the
// other until its own part expires, and a close without a viewer ends both.
func TestTapCountsItsViewers(t *testing.T) {
	r, _, c := newTestRack(testConfig())
	lookup := lookupOf(map[string]Viewer{"codec": nil})
	openAs := func(viewer string, ttl time.Duration) Reply {
		return r.Handle(Request{Op: OpOpen, Gear: "codec", Port: "in", TTLMillis: ttl.Milliseconds(), Viewer: viewer}, lookup)
	}

	require.Equal(t, 1, openAs("a", 30*time.Second).Taps[0].Viewers)
	rep := openAs("b", 10*time.Second)
	require.Equal(t, 2, rep.Taps[0].Viewers)
	require.Equal(t, c.now().Add(30*time.Second), rep.Taps[0].Expires, "the tap lives as long as its longest viewer")

	rep = r.Handle(Request{Op: OpClose, Gear: "codec", Port: "in", Viewer: "a"}, lookup)
	require.True(t, rep.OK)
	require.Len(t, rep.Taps, 1, "b still watches")
	require.Equal(t, 1, rep.Taps[0].Viewers)
	require.True(t, r.Active("codec", "in"))

	c.advance(11 * time.Second)
	list := r.Handle(Request{Op: OpList}, lookup)
	require.Empty(t, list.Taps, "b's part expired, and a left")

	openAs("a", 30*time.Second)
	openAs("b", 30*time.Second)
	rep = r.Handle(Request{Op: OpClose, Gear: "codec", Port: "in"}, lookup)
	require.Empty(t, rep.Taps)
	require.False(t, r.Active("codec", "in"), "a close without a viewer ends every part")
}

// The last viewer to leave closes the tap.
func TestTapClosesWithItsLastViewer(t *testing.T) {
	r, _, _ := newTestRack(testConfig())
	lookup := lookupOf(map[string]Viewer{"codec": nil})
	r.Handle(Request{Op: OpOpen, Gear: "codec", Port: "out", TTLMillis: 30000, Viewer: "a"}, lookup)
	rep := r.Handle(Request{Op: OpClose, Gear: "codec", Port: "out", Viewer: "a"}, lookup)
	require.True(t, rep.OK)
	require.Empty(t, rep.Taps)
	require.False(t, r.Active("codec", "out"))
}
