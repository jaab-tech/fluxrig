// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/gears"
	"github.com/jaab-tech/fluxrig/pkg/idgen"
	"github.com/jaab-tech/fluxrig/pkg/registry"
	"github.com/jaab-tech/fluxrig/pkg/sdk"
	"github.com/jaab-tech/fluxrig/pkg/tap"
)

// tappableSink is a sink gear that can be tapped: its view is the payload.
type tappableSink struct{ sinkGear }

func (g *tappableSink) TapView(msg *fluxmsg.FluxMsg, _ bool) (tap.View, error) {
	return tap.View{MTI: "0100", Fields: []tap.Field{{ID: 48, Value: string(msg.RawPayload)}}}, nil
}

// tappableSource is a source gear that can be tapped.
type tappableSource struct{ sourceGear }

func (g *tappableSource) TapView(*fluxmsg.FluxMsg, bool) (tap.View, error) {
	return tap.View{MTI: "0100"}, nil
}

type recordSink struct {
	mu   sync.Mutex
	recs []tap.Record
}

func (s *recordSink) publish(_ string, data []byte) error {
	var rec tap.Record
	if err := json.Unmarshal(data, &rec); err != nil {
		return err
	}
	s.mu.Lock()
	s.recs = append(s.recs, rec)
	s.mu.Unlock()
	return nil
}

func (s *recordSink) all() []tap.Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]tap.Record(nil), s.recs...)
}

func newTapManager(t *testing.T) (*Manager, *tappableSource, *tappableSink) {
	t.Helper()
	mid := uuid.New()
	gen, _ := idgen.New(mid)
	mgr := NewManager(mid, "rack-a", &deadBus{}, gen, &MockManager{}, time.Second, 300*time.Millisecond, 20*time.Millisecond, false, false, nil)
	src := &tappableSource{sourceGear{emit: make(chan func(*fluxmsg.FluxMsg), 1)}}
	sink := &tappableSink{}
	mgr.factory.Register("test_source", func() sdk.NativeGear { return src })
	mgr.factory.Register("test_sink", func() sdk.NativeGear { return sink })
	return mgr, src, sink
}

func openTap(t *testing.T, mgr *Manager, gear, port string) tap.Reply {
	t.Helper()
	return mgr.taps.Load().Handle(tap.Request{Op: tap.OpOpen, Gear: gear, Port: port, TTLMillis: time.Minute.Milliseconds()}, mgr.lookupTappable)
}

// What crosses a tapped port reaches its tap, with the port and direction it
// crossed; what crosses a port that is not tapped does not.
func TestManager_TapCopiesWhatCrossesATappedPort(t *testing.T) {
	mgr, src, sink := newTapManager(t)
	defer mgr.Shutdown()
	records := &recordSink{}
	mgr.taps.Store(tap.NewRack("rack-a", tap.Config{}, records.publish))
	require.NoError(t, mgr.ApplyScenario(context.Background(), twoGears("rack-a", "rack-a", "")))

	require.True(t, openTap(t, mgr, "dst", "in").OK)
	emit := <-src.emit
	emit(cardMessage())
	require.NoError(t, mgr.lane.quiesce(context.Background()))
	require.Len(t, sink.received(), 1)

	recs := records.all()
	require.Len(t, recs, 1, "only the tapped port is copied")
	require.Equal(t, "dst", recs[0].Gear)
	require.Equal(t, "in", recs[0].Port)
	require.Equal(t, tap.In, recs[0].Direction)
	require.Equal(t, sink.received()[0].FluxID.String(), recs[0].MsgID)
	require.Equal(t, "lanes:v1.0", recs[0].ScenarioURN, "the record names the scenario as the store does")

	require.True(t, openTap(t, mgr, "src", "out").OK)
	emit(cardMessage())
	require.NoError(t, mgr.lane.quiesce(context.Background()))
	recs = records.all()
	require.Len(t, recs, 3)
	require.Equal(t, "src", recs[1].Gear)
	require.Equal(t, tap.Out, recs[1].Direction)
	require.Equal(t, "out", recs[1].Port)
	require.Equal(t, recs[1].MsgID, recs[2].MsgID, "the same message, out of src and into dst")
}

// A gear that knows no spec can be tapped: its record carries the message
// itself. A gear or a port that the running scenario does not have is
// refused.
func TestManager_TapAnyPortOfTheScenario(t *testing.T) {
	mgr, src, _ := newLaneManager(t, &deadBus{}, "rack-a")
	defer mgr.Shutdown()
	records := &recordSink{}
	mgr.taps.Store(tap.NewRack("rack-a", tap.Config{}, records.publish))
	require.NoError(t, mgr.ApplyScenario(context.Background(), twoGears("rack-a", "rack-a", "")))

	require.True(t, openTap(t, mgr, "dst", "in").OK)
	require.Equal(t, tap.CodeUnknownPort, openTap(t, mgr, "dst", "nope").Code)
	require.Equal(t, tap.CodeUnknownGear, openTap(t, mgr, "nope", "in").Code)

	emit := <-src.emit
	m := cardMessage()
	m.Metadata = map[string]string{"conn.id": "c-1"}
	emit(m)
	require.NoError(t, mgr.lane.quiesce(context.Background()))
	recs := records.all()
	require.Len(t, recs, 1)
	require.Empty(t, recs[0].MTI, "a gear without a spec gives no fields")
	require.Equal(t, "c-1", recs[0].Metadata["conn.id"])
	require.True(t, recs[0].PayloadWithheld, "a masked tap withholds the payload")
	require.NotEmpty(t, recs[0].Path)
}

// A scenario that no longer has the gear closes its tap.
func TestManager_NewScenarioClosesTheTapOfAGoneGear(t *testing.T) {
	mgr, src, _ := newTapManager(t)
	defer mgr.Shutdown()
	mgr.taps.Store(tap.NewRack("rack-a", tap.Config{}, (&recordSink{}).publish))
	require.NoError(t, mgr.ApplyScenario(context.Background(), twoGears("rack-a", "rack-a", "")))
	<-src.emit // the source is started again by the next scenario
	require.True(t, openTap(t, mgr, "dst", "in").OK)

	only := &registry.Scenario{
		Meta:  registry.ScenarioMeta{Name: "lanes", Version: "2.0"},
		Gears: []registry.GearSpec{{Name: "src", Type: "test_source", Deploy: "rack-a"}},
	}
	require.NoError(t, mgr.ApplyScenario(context.Background(), only))
	require.False(t, mgr.taps.Load().Active("dst", "in"))
}

// coreBus is a bus whose core connection is a real NATS connection.
type coreBus struct {
	deadBus
	nc *nats.Conn
}

func (b *coreBus) Core() any { return b.nc }

// Over a NATS that enforces the permissions the Rack is generated with, the
// Mixer opens a tap with a request and reads the records; another Rack can do
// neither on this Rack's subjects.
func TestManager_TapOverARealNATS(t *testing.T) {
	sc := twoGears("rack-a", "rack-a", "")
	names := PermissionSubjects{Stream: "flux-msg", Telemetry: "flux.telemetry"}
	f := gears.NewFactory()
	f.Register("test_source", func() sdk.NativeGear { return &sourceGear{} })
	f.Register("test_sink", func() sdk.NativeGear { return &sinkGear{} })
	rackUser := func(name string) *natsserver.User {
		p := RackPermissions(sc, name, names, f.Manifest)
		return &natsserver.User{Username: name, Password: name, Permissions: &natsserver.Permissions{
			Publish:   &natsserver.SubjectPermission{Allow: p.Publish},
			Subscribe: &natsserver.SubjectPermission{Allow: p.Subscribe},
			Response:  &natsserver.ResponsePermission{MaxMsgs: 1},
		}}
	}
	srv, err := natsserver.NewServer(&natsserver.Options{
		Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true,
		Users: []*natsserver.User{rackUser("rack-a"), rackUser("rack-b"), {Username: "mixer", Password: "mixer"}},
	})
	require.NoError(t, err)
	go srv.Start()
	t.Cleanup(srv.Shutdown)
	require.True(t, srv.ReadyForConnections(5*time.Second))

	connect := func(user string) *nats.Conn {
		nc, errConn := nats.Connect(srv.ClientURL(), nats.UserInfo(user, user), nats.CustomInboxPrefix("_INBOX_"+user))
		require.NoError(t, errConn)
		t.Cleanup(nc.Close)
		return nc
	}

	mgr, src, _ := newTapManager(t)
	defer mgr.Shutdown()
	mgr.busRef.set(&coreBus{nc: connect("rack-a")})
	mgr.SetTapConfig(tap.Config{})
	require.NoError(t, mgr.ApplyScenario(context.Background(), sc))

	mixer := connect("mixer")
	got := make(chan tap.Record, 4)
	_, err = mixer.Subscribe(tap.RackSubjects("rack-a"), func(m *nats.Msg) {
		var rec tap.Record
		if json.Unmarshal(m.Data, &rec) == nil {
			got <- rec
		}
	})
	require.NoError(t, err)
	require.NoError(t, mixer.Flush())

	req, _ := json.Marshal(tap.Request{Op: tap.OpOpen, Gear: "dst", Port: "in", TTLMillis: 60_000})
	resp, err := mixer.Request(tap.CtrlSubject("rack-a"), req, 5*time.Second)
	require.NoError(t, err)
	var rep tap.Reply
	require.NoError(t, json.Unmarshal(resp.Data, &rep))
	require.True(t, rep.OK, "open: %+v", rep)

	// Another Rack may not ask rack-a for a tap.
	other := connect("rack-b")
	_, err = other.Request(tap.CtrlSubject("rack-a"), req, 500*time.Millisecond)
	require.Error(t, err)

	emit := <-src.emit
	emit(cardMessage())
	select {
	case rec := <-got:
		require.Equal(t, "dst", rec.Gear)
		require.Equal(t, "in", rec.Port)
		require.Equal(t, "rack-a", rec.Rack)
	case <-time.After(5 * time.Second):
		t.Fatal("the record never reached the Mixer")
	}
}

// A Rack replaces its Manager when it enrolls. The Manager it stops must stop
// answering tap requests: one with no gears answers unknown_gear, and the
// Mixer takes whichever reply comes first.
func TestManager_ShutdownStopsAnsweringTapRequests(t *testing.T) {
	srv, err := natsserver.NewServer(&natsserver.Options{Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true})
	require.NoError(t, err)
	go srv.Start()
	t.Cleanup(srv.Shutdown)
	require.True(t, srv.ReadyForConnections(5*time.Second))
	nc, err := nats.Connect(srv.ClientURL())
	require.NoError(t, err)
	t.Cleanup(nc.Close)

	mgr, _, _ := newTapManager(t)
	mgr.busRef.set(&coreBus{nc: nc})
	before := srv.NumSubscriptions()
	mgr.SetTapConfig(tap.Config{})
	require.NoError(t, nc.Flush())
	require.Eventually(t, func() bool { return srv.NumSubscriptions() == before+1 },
		5*time.Second, 10*time.Millisecond, "the Manager answers tap requests")

	mgr.Shutdown()
	require.NoError(t, nc.Flush())
	require.Eventually(t, func() bool { return srv.NumSubscriptions() == before },
		5*time.Second, 10*time.Millisecond, "a stopped Manager still answers tap requests")
}

// A port whose scenario declares a tap is tapped from the apply on, with no
// request, and keeps its records; the next scenario without it closes it.
func TestManager_ScenarioOpensItsTaps(t *testing.T) {
	mgr, src, sink := newTapManager(t)
	defer mgr.Shutdown()
	records := &recordSink{}
	mgr.taps.Store(tap.NewRack("rack-a", tap.Config{}, records.publish))
	sc := twoGears("rack-a", "rack-a", "")
	for i := range sc.Gears {
		if sc.Gears[i].Name == "dst" {
			sc.Gears[i].Taps = map[string]*registry.GearTap{"in": {Keep: "1h"}}
		}
	}
	require.NoError(t, mgr.ApplyScenario(context.Background(), sc))
	require.True(t, mgr.taps.Load().Active("dst", "in"))
	require.False(t, mgr.taps.Load().Active("dst", "out"))

	emit := <-src.emit
	emit(cardMessage())
	require.NoError(t, mgr.lane.quiesce(context.Background()))
	require.Len(t, sink.received(), 1)
	recs := records.all()
	require.Len(t, recs, 1, "the kept copy only: nobody watches")
	require.Equal(t, time.Hour.Milliseconds(), recs[0].KeepMillis)

	sc.Gears = append([]registry.GearSpec(nil), sc.Gears...)
	for i := range sc.Gears {
		sc.Gears[i].Taps = nil
	}
	sc.Meta.Version = "2.0"
	require.NoError(t, mgr.ApplyScenario(context.Background(), sc))
	require.False(t, mgr.taps.Load().Active("dst", "in"))
}

// eagerSource sends a message from Start, as a source that generates does.
type eagerSource struct{ tappableSource }

func (g *eagerSource) Start(_ context.Context, emit func(*fluxmsg.FluxMsg)) error {
	emit(cardMessage())
	return nil
}

// The first message of a gear reaches the tap its scenario declares, also when
// the gear sends it while it starts.
func TestManager_AScenarioTapSeesTheFirstMessage(t *testing.T) {
	mgr, _, _ := newTapManager(t)
	defer mgr.Shutdown()
	src := &eagerSource{}
	mgr.factory.Register("test_source", func() sdk.NativeGear { return src })
	records := &recordSink{}
	mgr.taps.Store(tap.NewRack("rack-a", tap.Config{}, records.publish))
	sc := twoGears("rack-a", "rack-a", "")
	for i := range sc.Gears {
		if sc.Gears[i].Name == "src" {
			sc.Gears[i].Taps = map[string]*registry.GearTap{"out": {Keep: "1h"}}
		}
	}
	require.NoError(t, mgr.ApplyScenario(context.Background(), sc))
	require.Len(t, records.all(), 1)
}
