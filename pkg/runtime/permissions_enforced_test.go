// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"errors"
	"sync"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/registry"
	"github.com/jaab-tech/fluxrig/pkg/sdk"
)

// The permissions RackPermissions writes hold on a real NATS: a Rack can
// publish a run report only under its own name, and cannot command the
// controller's targets or write evidence under another Rack's name. This is
// what lets the controller trust the Rack a report's subject names.
func TestRunReportPermissionsHoldOnARealNATS(t *testing.T) {
	sc := &registry.Scenario{Gears: []registry.GearSpec{
		{Name: "ctl", Type: "loadctl", Deploy: "rack-a"},
		{Name: "src", Type: "plain", Deploy: "rack-b"},
	}}
	manifest := func(gearType string) (sdk.Manifest, bool) {
		if gearType != "loadctl" {
			return sdk.Manifest{}, true
		}
		return sdk.Manifest{BusNeeds: func(map[string]any) []sdk.BusNeed {
			return []sdk.BusNeed{{Kind: sdk.BusRunControl, Targets: []string{"src"}, Subject: "flux.record.test"}}
		}}, true
	}
	names := PermissionSubjects{Stream: "flux-msg", Telemetry: "flux.telemetry"}
	user := func(name string) *natsserver.User {
		p := RackPermissions(sc, name, names, manifest)
		return &natsserver.User{Username: name, Password: name, Permissions: &natsserver.Permissions{
			Publish:   &natsserver.SubjectPermission{Allow: p.Publish},
			Subscribe: &natsserver.SubjectPermission{Allow: p.Subscribe},
		}}
	}
	srv, err := natsserver.NewServer(&natsserver.Options{
		Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true,
		Users: []*natsserver.User{user("rack-a"), user("rack-b")},
	})
	require.NoError(t, err)
	go srv.Start()
	t.Cleanup(srv.Shutdown)
	require.True(t, srv.ReadyForConnections(5*time.Second))

	// The controller's Rack listens for the reports of its runs.
	ctl, err := nats.Connect(srv.ClientURL(), nats.UserInfo("rack-a", "rack-a"),
		nats.CustomInboxPrefix("_INBOX_rack-a"))
	require.NoError(t, err)
	t.Cleanup(ctl.Close)
	got := make(chan string, 8)
	_, err = ctl.Subscribe("flux.runstats.ctl.>", func(m *nats.Msg) { got <- m.Subject })
	require.NoError(t, err)
	require.NoError(t, ctl.Flush())

	// rack-b records every operation the server refuses it.
	var mu sync.Mutex
	var refused int
	b, err := nats.Connect(srv.ClientURL(), nats.UserInfo("rack-b", "rack-b"),
		nats.CustomInboxPrefix("_INBOX_rack-b"),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			if errors.Is(err, nats.ErrPermissionViolation) {
				mu.Lock()
				refused++
				mu.Unlock()
			}
		}))
	require.NoError(t, err)
	t.Cleanup(b.Close)

	// Each of these is something rack-b must not do.
	for _, subject := range []string{
		"flux.runstats.ctl.rack-a",  // report under rack-a's name
		"flux.ctrl.src",             // command the controller's target
		"flux.record.test.rack-a.x", // write evidence as rack-a
		"flux.record.test.rack-b.x", // write evidence at all: it runs no controller
	} {
		require.NoError(t, b.Publish(subject, []byte(`{}`)))
	}
	// And this it may: report under its own name. It goes last, so once it
	// arrives anything published before it has had its chance to arrive too.
	require.NoError(t, b.Publish("flux.runstats.ctl.rack-b", []byte(`{}`)))
	require.NoError(t, b.Flush())

	select {
	case subject := <-got:
		require.Equal(t, "flux.runstats.ctl.rack-b", subject, "the only report that reaches the controller is rack-b's own")
	case <-time.After(5 * time.Second):
		t.Fatal("rack-b's report under its own name never arrived")
	}
	require.Empty(t, got, "nothing published under another name reached the controller")
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return refused == 4
	}, 5*time.Second, 10*time.Millisecond, "the server refuses each of the four")
}
