// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/bus"
	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/gearctl"
	"github.com/jaab-tech/fluxrig/pkg/idgen"
	"github.com/jaab-tech/fluxrig/pkg/registry"
	"github.com/jaab-tech/fluxrig/pkg/sdk"
)

// countingSinks hands out a new sink for every gear it creates, so a test can
// tell the instance a restart made from the first.
type countingSinks struct {
	made atomic.Int32
}

func (c *countingSinks) create() sdk.NativeGear {
	c.made.Add(1)
	return &sinkGear{}
}

// running is the instance of gear dst that runs now.
func running(t *testing.T, mgr *Manager) *sinkGear {
	t.Helper()
	mgr.mu.Lock()
	defer mgr.mu.Unlock()
	g, ok := mgr.activeGears["dst"].(*sinkGear)
	require.True(t, ok, "dst runs")
	return g
}

func newControlledManager(t *testing.T, b bus.Bus) (*Manager, *sourceGear, *countingSinks) {
	t.Helper()
	mid := uuid.New()
	gen, _ := idgen.New(mid)
	mgr := NewManager(mid, "rack-a", b, gen, &MockManager{}, time.Second, 300*time.Millisecond, 20*time.Millisecond, false, false, nil)
	mgr.SetStopConfig(100*time.Millisecond, 0)
	src := &sourceGear{emit: make(chan func(*fluxmsg.FluxMsg), 1)}
	sinks := &countingSinks{}
	mgr.factory.Register("test_source", func() sdk.NativeGear { return src })
	mgr.factory.Register("test_sink", sinks.create)
	return mgr, src, sinks
}

// A paused gear receives nothing; what its lane wire brings waits, and reaches
// the new instance that a resume starts.
func TestGearControl_PauseHoldsTheLaneAndResumeDeliversIt(t *testing.T) {
	mgr, src, _ := newControlledManager(t, &deadBus{})
	defer mgr.Shutdown()
	require.NoError(t, mgr.ApplyScenario(context.Background(), twoGears("rack-a", "rack-a", "")))
	first := running(t, mgr)
	emit := <-src.emit

	g, err := mgr.PauseGear("dst", "api", "maintenance")
	require.NoError(t, err)
	assert.Equal(t, gearctl.StatePaused, g.State)
	assert.Equal(t, "maintenance", g.Reason)

	emit(cardMessage())
	emit(cardMessage())
	time.Sleep(50 * time.Millisecond)
	assert.Empty(t, first.received(), "a paused gear receives nothing")

	g, err = mgr.ResumeGear("dst", "api")
	require.NoError(t, err)
	assert.Equal(t, gearctl.StateRunning, g.State)
	assert.Equal(t, 1, g.Restarts)
	second := running(t, mgr)
	require.NoError(t, mgr.lane.quiesce(context.Background()))
	assert.Len(t, second.received(), 2, "what waited reaches the new instance")
	assert.Empty(t, first.received())
	assert.NotSame(t, first, second)
}

// A restart puts a new instance in place and the traffic goes on to it.
func TestGearControl_RestartStartsANewInstance(t *testing.T) {
	mgr, src, _ := newControlledManager(t, &deadBus{})
	defer mgr.Shutdown()
	require.NoError(t, mgr.ApplyScenario(context.Background(), twoGears("rack-a", "rack-a", "")))
	first := running(t, mgr)
	emit := <-src.emit
	emit(cardMessage())
	require.NoError(t, mgr.lane.quiesce(context.Background()))
	require.Len(t, first.received(), 1)

	g, err := mgr.RestartGear("dst", "api", "config check")
	require.NoError(t, err)
	assert.Equal(t, gearctl.StateRunning, g.State)
	second := running(t, mgr)
	emit(cardMessage())
	require.NoError(t, mgr.lane.quiesce(context.Background()))
	assert.Len(t, second.received(), 1)
	assert.Len(t, first.received(), 1)
}

// A gear that does not start again stays paused, and says why.
func TestGearControl_AResumeThatFailsLeavesTheGearPaused(t *testing.T) {
	mgr, _, _ := newControlledManager(t, &deadBus{})
	defer mgr.Shutdown()
	require.NoError(t, mgr.ApplyScenario(context.Background(), twoGears("rack-a", "rack-a", "")))
	_, err := mgr.PauseGear("dst", "api", "")
	require.NoError(t, err)

	mgr.factory.Register("test_sink", func() sdk.NativeGear { return &MockGear{InitErr: assert.AnError} })
	g, err := mgr.ResumeGear("dst", "api")
	require.Error(t, err)
	assert.Equal(t, gearctl.StatePaused, g.State)
	assert.NotEmpty(t, g.Error)
	assert.Equal(t, gearctl.CodeStartFailed, refusal(err).Code)
}

// An injected message reaches the gear by the path of a wire, marked as
// injected; a paused gear, an unknown gear and a port nothing listens on are
// refused.
func TestGearControl_Inject(t *testing.T) {
	mgr, _, _ := newControlledManager(t, &deadBus{})
	defer mgr.Shutdown()
	require.NoError(t, mgr.ApplyScenario(context.Background(), twoGears("rack-a", "rack-a", "")))
	sink := running(t, mgr)

	id, err := mgr.InjectMessage(context.Background(), "dst", "in", "api", []byte("0800"), nil, map[string]string{"note": "x"})
	require.NoError(t, err)
	got := sink.received()
	require.Len(t, got, 1)
	assert.Equal(t, id, got[0].FluxID.String())
	assert.Equal(t, "0800", string(got[0].RawPayload))
	assert.Equal(t, "true", got[0].Metadata[MetaInjected])
	assert.Equal(t, "api", got[0].Metadata[MetaInjectedBy])
	assert.Equal(t, "x", got[0].Metadata["note"])
	require.NotEmpty(t, got[0].Path, "the delivery stamps a hop")

	_, err = mgr.InjectMessage(context.Background(), "dst", "in_reply", "api", nil, nil, nil)
	assert.Equal(t, gearctl.CodeUnknownPort, refusal(err).Code)
	_, err = mgr.InjectMessage(context.Background(), "nothing", "in", "api", nil, nil, nil)
	assert.Equal(t, gearctl.CodeUnknownGear, refusal(err).Code)

	_, err = mgr.PauseGear("dst", "api", "")
	require.NoError(t, err)
	_, err = mgr.InjectMessage(context.Background(), "dst", "in", "api", nil, nil, nil)
	assert.Equal(t, gearctl.CodePaused, refusal(err).Code)
}

// wireCountingBus counts the subscriptions of the wires and their ends.
type wireCountingBus struct {
	MockBus
	subs, unsubs atomic.Int32
}

type countedSub struct{ b *wireCountingBus }

func (s countedSub) Unsubscribe() error { s.b.unsubs.Add(1); return nil }

func (b *wireCountingBus) Subscribe(subject string, h bus.Handler) (bus.Subscription, error) {
	if _, err := b.MockBus.Subscribe(subject, h); err != nil {
		return nil, err
	}
	b.subs.Add(1)
	return countedSub{b}, nil
}

// A pause lets go of a bus wire into the gear, so the stream keeps what comes,
// and a resume binds it again.
func TestGearControl_PauseLetsGoOfTheBusWire(t *testing.T) {
	b := &wireCountingBus{}
	mgr, _, _ := newControlledManager(t, b)
	defer mgr.Shutdown()
	require.NoError(t, mgr.ApplyScenario(context.Background(), twoGears("rack-a", "rack-a", registry.LaneGuaranteed)))
	subs := b.subs.Load()

	_, err := mgr.PauseGear("dst", "api", "")
	require.NoError(t, err)
	assert.Equal(t, int32(1), b.unsubs.Load())
	_, err = mgr.ResumeGear("dst", "api")
	require.NoError(t, err)
	assert.Equal(t, subs+1, b.subs.Load())

	states := mgr.GearStates()
	require.Len(t, states, 2)
	assert.Equal(t, "dst", states[0].Gear)
	assert.Equal(t, []string{"in"}, states[0].Inputs)
}

// A scenario applied over a paused gear does not wait for it: what waited in
// the lane for it is dropped with it.
func TestGearControl_ApplyOverAPausedGear(t *testing.T) {
	mgr, src, _ := newControlledManager(t, &deadBus{})
	defer mgr.Shutdown()
	require.NoError(t, mgr.ApplyScenario(context.Background(), twoGears("rack-a", "rack-a", "")))
	emit := <-src.emit
	_, err := mgr.PauseGear("dst", "api", "")
	require.NoError(t, err)
	emit(cardMessage())

	start := time.Now()
	require.NoError(t, mgr.ApplyScenario(context.Background(), twoGears("rack-a", "rack-a", "")))
	assert.Less(t, time.Since(start), mgr.stopQuiesce, "the stop did not wait for the paused gear")
	g := mgr.GearStates()
	require.Len(t, g, 2)
	assert.Equal(t, gearctl.StateRunning, g[0].State, "the new scenario runs the gear")
}
