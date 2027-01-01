// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"net"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/gears"
	"github.com/jaab-tech/fluxrig/pkg/registry"
	"github.com/jaab-tech/fluxrig/pkg/sdk"
	"github.com/jaab-tech/fluxrig/pkg/tap"
)

// The records to store that a Rack makes while the bus is away are in the
// stream once it is back, each of them once. The server enforces the
// permissions the Rack is generated with, so they cover the acknowledgement
// of the stream too.
func TestManager_KeptTapRecordsSurviveAnOutage(t *testing.T) {
	sc := twoGears("rack-a", "rack-a", "")
	for i := range sc.Gears {
		if sc.Gears[i].Name == "dst" {
			sc.Gears[i].Taps = map[string]*registry.GearTap{"in": {Keep: "1h"}}
		}
	}
	f := gears.NewFactory()
	f.Register("test_source", func() sdk.NativeGear { return &sourceGear{} })
	f.Register("test_sink", func() sdk.NativeGear { return &sinkGear{} })
	p := RackPermissions(sc, "rack-a", PermissionSubjects{Stream: "flux-msg", Telemetry: "flux.telemetry"}, f.Manifest)
	opts := &natsserver.Options{
		Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true, JetStream: true, StoreDir: t.TempDir(),
		Users: []*natsserver.User{
			{Username: "rack-a", Password: "rack-a", Permissions: &natsserver.Permissions{
				Publish:   &natsserver.SubjectPermission{Allow: p.Publish},
				Subscribe: &natsserver.SubjectPermission{Allow: p.Subscribe},
			}},
			{Username: "mixer", Password: "mixer"},
		},
	}
	start := func() *natsserver.Server {
		srv, err := natsserver.NewServer(opts)
		require.NoError(t, err)
		go srv.Start()
		require.True(t, srv.ReadyForConnections(10*time.Second))
		return srv
	}
	srv := start()
	defer func() { srv.Shutdown() }()
	opts.Port = srv.Addr().(*net.TCPAddr).Port

	connect := func(user string) *nats.Conn {
		nc, err := nats.Connect(srv.ClientURL(), nats.UserInfo(user, user), nats.CustomInboxPrefix("_INBOX_"+user),
			nats.MaxReconnects(-1), nats.ReconnectWait(50*time.Millisecond))
		require.NoError(t, err)
		t.Cleanup(nc.Close)
		return nc
	}
	js, err := jetstream.New(connect("mixer"))
	require.NoError(t, err)
	_, err = js.CreateStream(context.Background(), jetstream.StreamConfig{Name: "flux-tap-records", Subjects: []string{tap.KeepSubjects}})
	require.NoError(t, err)

	mgr, src, _ := newTapManager(t)
	defer mgr.Shutdown()
	rack := connect("rack-a")
	mgr.busRef.set(&coreBus{nc: rack})
	mgr.SetTapConfig(tap.Config{})
	require.NoError(t, mgr.ApplyScenario(context.Background(), sc))
	emit := <-src.emit

	stored := func() uint64 {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		s, errStream := js.Stream(ctx, "flux-tap-records")
		if errStream != nil {
			return 0
		}
		return s.CachedInfo().State.Msgs
	}
	send := func(n int) {
		for range n {
			emit(cardMessage())
		}
	}
	send(20)
	require.Eventually(t, func() bool { return stored() == 20 }, 10*time.Second, 20*time.Millisecond)

	srv.Shutdown()
	srv.WaitForShutdown()
	require.Eventually(t, func() bool { return !rack.IsConnected() }, 5*time.Second, 10*time.Millisecond)
	send(50)
	srv = start()
	send(5)
	require.Eventually(t, func() bool { return stored() == 75 }, 20*time.Second, 50*time.Millisecond)
	time.Sleep(300 * time.Millisecond)
	require.EqualValues(t, 75, stored(), "no record twice")

	// What waits when the Rack stops is sent before it ends.
	send(3)
	mgr.Shutdown()
	require.EqualValues(t, 78, stored())
}
