// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package topology

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const twoPartiesScenario = `
meta: {name: two-parties, version: "1.0.0"}
racks:
  - name: rack-switch
  - name: rack-issuer
gears:
  - name: source
    type: bento
    deploy: rack-switch
    labels: {name: Public API, played_by: mempool.space}
  - name: send
    type: io_iso8583
    deploy: rack-switch
    config: {mode: client, connect: "rack-issuer:18583"}
  - name: listen
    type: io_iso8583
    deploy: rack-issuer
    config: {mode: server, bind: "0.0.0.0:18583"}
  - name: sink
    type: bento
    deploy: rack-switch
    labels: {name: Ledger}
wires:
  - {from: source.out, to: send.in}
  - {from: send.out, to: sink.in}
`

// A client that dials another Rack by name reaches the server that listens on
// every interface of that Rack: one socket, not two strangers.
func TestASocketCrossesRacksByRackName(t *testing.T) {
	m := build(t, twoPartiesScenario)
	require.Equal(t, []SocketEdge{{From: "send", To: "listen", Label: "socket rack-issuer:18583"}}, m.Sockets)
	for _, e := range m.Externals {
		require.NotEqual(t, "send", e.Gear, "the client is not drawn as dialling an outsider")
		require.NotEqual(t, "listen", e.Gear, "the server is not drawn as dialled by outsiders")
	}
}

// Only a server that another host can reach is matched by Rack name.
func TestASocketOnTheLoopbackDoesNotCrossRacks(t *testing.T) {
	loopback := strings.Replace(twoPartiesScenario, `bind: "0.0.0.0:18583"`, `bind: "127.0.0.1:18583"`, 1)
	m := build(t, loopback)
	require.Empty(t, m.Sockets)
	require.Equal(t, "External endpoint (rack-issuer:18583)", externalOf(m, "send").Title)

	otherRack := strings.Replace(twoPartiesScenario, `connect: "rack-issuer:18583"`, `connect: "rack-switch:18583"`, 1)
	require.Empty(t, build(t, otherRack).Sockets, "the server is on rack-issuer, not on rack-switch")
}

// A gear that is not an I/O gear can name its far side too. The gear opens the
// connection, to read or to write, so neither far side dials the gear. Neither
// is a socket.
func TestASourceAndASinkNameTheirFarSide(t *testing.T) {
	m := build(t, twoPartiesScenario)

	api := externalOf(m, "source")
	require.Equal(t, "Public API", api.Title)
	require.Equal(t, "Played by mempool.space. source reads it.", api.Desc)
	require.False(t, api.Inbound, "the source connects to the API it reads")
	require.False(t, api.Socket)
	require.Equal(t, "read by source", api.Label)
	require.Empty(t, m.Gears["source"].Tags, "far side labels are not tags of the gear")

	ledger := externalOf(m, "sink")
	require.Equal(t, "Ledger", ledger.Title)
	require.False(t, ledger.Inbound)
	require.False(t, ledger.Socket)
	require.Empty(t, m.Problems)
}

// A gear in the middle of a path has no single direction to its far side, and
// the model does not guess one.
func TestAFarSideNeedsASourceOrASink(t *testing.T) {
	middle := strings.Replace(twoPartiesScenario, "  - name: sink\n    type: bento\n    deploy: rack-switch\n    labels: {name: Ledger}\n",
		"  - name: sink\n    type: bento\n    deploy: rack-switch\n    labels: {name: Ledger}\n  - name: after\n    type: bento\n    deploy: rack-switch\n", 1)
	middle = strings.Replace(middle, "  - {from: send.out, to: sink.in}\n", "  - {from: send.out, to: sink.in}\n  - {from: sink.out, to: after.in}\n", 1)
	m := build(t, middle)
	for _, e := range m.Externals {
		require.NotEqual(t, "sink", e.Gear)
	}
	require.True(t, hasProblem(m, `gear "sink"`, "neither a source nor a sink"), m.Problems)
}
