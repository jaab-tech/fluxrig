// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package observer

import (
	"context"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/ctrl"
	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/runstats"
	"github.com/jaab-tech/fluxrig/pkg/sdk"
)

// emitted is one message the observer passed on, and the port it took.
type emitted struct {
	port string
	msg  *fluxmsg.FluxMsg
}

type capEmitter struct {
	mu  sync.Mutex
	out []emitted
}

func (c *capEmitter) Emit(port string, msg *fluxmsg.FluxMsg) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.out = append(c.out, emitted{port, msg})
	return nil
}

// capCP records what the observer publishes on the control plane.
type capCP struct {
	mu        sync.Mutex
	published []ctrl.Command
	targets   []string
}

func (c *capCP) Publish(target string, cmd ctrl.Command) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.targets = append(c.targets, target)
	c.published = append(c.published, cmd)
	return nil
}

func (c *capCP) Subscribe(string) (<-chan ctrl.Command, error) { return make(chan ctrl.Command), nil }

type testCtx struct {
	sdk.GearContext
	em *capEmitter
	cp ctrl.ControlPlane
}

func (c *testCtx) Emitter() sdk.PortEmitter { return c.em }
func (c *testCtx) ControlPlane() any        { return c.cp }
func (c *testCtx) GearName() string         { return "observer-1" }

// clock is a settable time source for the observer.
type clock struct{ t time.Time }

func (c *clock) now() time.Time          { return c.t }
func (c *clock) advance(d time.Duration) { c.t = c.t.Add(d) }

func newObserver(t *testing.T, extra map[string]any) (*Gear, *capEmitter, *capCP, *clock) {
	t.Helper()
	cfg := map[string]any{
		"correlation_key": []any{"stan", "terminal"},
		"code_field":      "result",
		"protocol":        "test-protocol",
		"ttl":             "10s",
	}
	for k, v := range extra {
		cfg[k] = v
	}
	em, cp := &capEmitter{}, &capCP{}
	clk := &clock{t: time.Unix(1_000_000, 0)}
	g := New()
	g.now = clk.now
	require.NoError(t, g.Init(&testCtx{GearContext: sdk.NewMockGearContext(cfg), em: em, cp: cp}))
	t.Cleanup(func() { _ = g.Stop() })
	return g, em, cp, clk
}

func req(stan string) *fluxmsg.FluxMsg {
	return &fluxmsg.FluxMsg{Data: map[string]any{"stan": stan, "terminal": "T1", "amount": "100"}}
}

func rep(stan, result string) *fluxmsg.FluxMsg {
	return &fluxmsg.FluxMsg{Data: map[string]any{"stan": stan, "terminal": "T1", "result": result}}
}

func TestRequestsAndRepliesPassUnchangedAndPair(t *testing.T) {
	g, em, _, clk := newObserver(t, nil)
	ctx := context.Background()

	in := req("000001")
	require.NoError(t, g.ProcessPort(ctx, "in", in))
	clk.advance(40 * time.Millisecond)
	out := rep("000001", "00")
	require.NoError(t, g.ProcessPort(ctx, "in_reply", out))

	require.Len(t, em.out, 2)
	require.Equal(t, "out", em.out[0].port)
	require.Same(t, in, em.out[0].msg, "the request passes as it came")
	require.Equal(t, "out_reply", em.out[1].port)
	require.Same(t, out, em.out[1].msg, "the reply passes as it came")

	r := g.current
	require.Equal(t, uint64(1), r.report.Received)
	require.Equal(t, uint64(1), r.report.Matched)
	require.Equal(t, uint64(1), r.latency.Count)
	require.Equal(t, map[string]uint64{"00": 1}, r.report.Codes)
	require.Empty(t, g.inFlight)
}

func TestTerminateReplyObservesButDoesNotPassTheReplyOn(t *testing.T) {
	g, em, _, _ := newObserver(t, map[string]any{"terminate_reply": true})
	ctx := context.Background()
	require.NoError(t, g.ProcessPort(ctx, "in", req("000001")))
	require.NoError(t, g.ProcessPort(ctx, "in_reply", rep("000001", "00")))

	require.Len(t, em.out, 1, "only the request leaves")
	require.Equal(t, uint64(1), g.current.report.Matched)
}

func TestTrafficItCannotTrackStillPassesAndIsCounted(t *testing.T) {
	g, em, _, _ := newObserver(t, map[string]any{"max_in_flight": 1})
	ctx := context.Background()

	noKey := &fluxmsg.FluxMsg{Data: map[string]any{"amount": "1"}}
	require.NoError(t, g.ProcessPort(ctx, "in", noKey))
	require.NoError(t, g.ProcessPort(ctx, "in", req("000001")))
	require.NoError(t, g.ProcessPort(ctx, "in", req("000001"))) // retransmission
	require.NoError(t, g.ProcessPort(ctx, "in", req("000002"))) // past max_in_flight
	require.NoError(t, g.ProcessPort(ctx, "in_reply", rep("999999", "00")))

	require.Len(t, em.out, 5, "every message passes")
	r := g.current.report
	require.Equal(t, uint64(4), r.Received)
	require.Equal(t, uint64(1), r.Errors, "no key")
	require.Equal(t, uint64(1), r.Duplicates)
	require.Equal(t, uint64(1), r.Dropped, "untracked past max_in_flight")
	require.Equal(t, uint64(1), r.Unmatched)
}

func TestARetransmissionDoesNotShortenTheRoundTrip(t *testing.T) {
	g, _, _, clk := newObserver(t, nil)
	ctx := context.Background()
	require.NoError(t, g.ProcessPort(ctx, "in", req("000001")))
	clk.advance(300 * time.Millisecond)
	require.NoError(t, g.ProcessPort(ctx, "in", req("000001")))
	clk.advance(10 * time.Millisecond)
	require.NoError(t, g.ProcessPort(ctx, "in_reply", rep("000001", "00")))

	// 310ms from the first request. Had the retransmission reset the time,
	// the round trip would read 10ms.
	require.Greater(t, g.current.latency.Quantile(0.5), 256*time.Millisecond)
}

func TestRequestsPastTheTTLExpireIntoTheirRun(t *testing.T) {
	g, _, _, clk := newObserver(t, nil)
	ctx := context.Background()
	require.NoError(t, g.ProcessPort(ctx, "in", req("000001")))
	first := g.current

	g.handleCommand(ctrl.Command{Cmd: ctrl.CmdSimStart, Src: "controller", Args: map[string]string{runstats.RunKey: "run-2"}})
	clk.advance(11 * time.Second)
	g.sweep()

	require.Equal(t, uint64(1), first.report.Expired, "the request expires in the run it belonged to")
	require.Equal(t, uint64(0), g.current.report.Expired)
	require.Empty(t, g.inFlight)
}

// capReports keeps every report the observer publishes.
type capReports struct {
	mu       sync.Mutex
	subjects []string
	bodies   [][]byte
}

func (c *capReports) Publish(subject string, data []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.subjects = append(c.subjects, subject)
	c.bodies = append(c.bodies, data)
	return nil
}

func (c *capReports) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.subjects)
}

func (c *capReports) last() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.subjects[len(c.subjects)-1]
}

func (c *capReports) lastBody() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.bodies[len(c.bodies)-1]
}

func TestStopSendsTheRunReportOnItsRacksSubject(t *testing.T) {
	g, _, _, clk := newObserver(t, nil)
	reports := &capReports{}
	g.reports, g.rack = reports, "rack-a"
	ctx := context.Background()

	g.handleCommand(ctrl.Command{Cmd: ctrl.CmdSimStart, Src: "sim-load", Args: map[string]string{runstats.RunKey: "run-1"}})
	require.NoError(t, g.ProcessPort(ctx, "in", req("000001")))
	require.NoError(t, g.ProcessPort(ctx, "in", req("000002")))
	clk.advance(20 * time.Millisecond)
	require.NoError(t, g.ProcessPort(ctx, "in_reply", rep("000001", "05")))
	g.handleCommand(ctrl.Command{Cmd: ctrl.CmdSimStop, Src: "sim-load"})

	require.Equal(t, []string{"flux.runstats.sim-load.rack-a"}, reports.subjects)
	rack, got, err := runstats.Decode("sim-load", reports.subjects[0], reports.bodies[0])
	require.NoError(t, err)
	require.Equal(t, "rack-a", rack)
	require.Equal(t, "observer-1", got.Gear)
	require.Equal(t, runstats.RoleObserver, got.Role)
	require.Equal(t, "test-protocol", got.Protocol)
	require.Equal(t, "run-1", got.RunID)
	require.Equal(t, uint64(2), got.Received)
	require.Equal(t, uint64(1), got.Matched)
	require.Equal(t, uint64(1), got.InFlight, "the request still waiting is in flight, not expired")
	require.Equal(t, map[string]uint64{"05": 1}, got.Codes)
	require.NotNil(t, got.Latency)
	require.Equal(t, uint64(1), got.Latency.Count)
	require.Equal(t, 20*time.Millisecond, got.Window())
}

// A run that asked for progress gets the counts so far, marked interim, while
// the run goes on, and the run goes on counting: the report at the end is the
// whole run.
func TestAnInterimReportCarriesTheCountsSoFarAndDoesNotEndTheRun(t *testing.T) {
	g, _, _, clk := newObserver(t, nil)
	reports := &capReports{}
	g.reports, g.rack = reports, "rack-a"
	ctx := context.Background()

	g.handleCommand(ctrl.Command{Cmd: ctrl.CmdSimStart, Src: "sim-load", Args: map[string]string{runstats.RunKey: "run-1"}})
	require.NoError(t, g.ProcessPort(ctx, "in", req("000001")))
	clk.advance(10 * time.Millisecond)
	require.NoError(t, g.ProcessPort(ctx, "in_reply", rep("000001", "00")))

	g.reportInterim(g.current)
	require.Len(t, reports.subjects, 1)
	_, first, err := runstats.Decode("sim-load", reports.subjects[0], reports.bodies[0])
	require.NoError(t, err)
	require.True(t, first.Interim)
	require.Equal(t, "run-1", first.RunID)
	require.Equal(t, uint64(1), first.Matched)

	// The run goes on: more traffic is counted, and the end report has it all.
	require.NoError(t, g.ProcessPort(ctx, "in", req("000002")))
	clk.advance(10 * time.Millisecond)
	require.NoError(t, g.ProcessPort(ctx, "in_reply", rep("000002", "00")))
	g.handleCommand(ctrl.Command{Cmd: ctrl.CmdSimStop, Src: "sim-load"})
	require.Len(t, reports.subjects, 2)
	_, last, err := runstats.Decode("sim-load", reports.subjects[1], reports.bodies[1])
	require.NoError(t, err)
	require.False(t, last.Interim, "the report that ends the run is not interim")
	require.Equal(t, uint64(2), last.Matched)
	require.Equal(t, uint64(2), last.Latency.Count)
}

// An interim report is sent only to a controller that asked for progress, and
// stops when the run does.
func TestProgressIsSentOnlyWhenAskedAndStopsWithTheRun(t *testing.T) {
	g, _, _, _ := newObserver(t, nil)
	reports := &capReports{}
	g.reports, g.rack = reports, "rack-a"

	// Not asked: nothing but the report at the end.
	g.handleCommand(ctrl.Command{Cmd: ctrl.CmdSimStart, Src: "sim-load", Args: map[string]string{runstats.RunKey: "run-1"}})
	require.Nil(t, g.stopProgress)
	g.handleCommand(ctrl.Command{Cmd: ctrl.CmdSimStop, Src: "sim-load"})
	require.Len(t, reports.subjects, 1)

	// Asked: reports arrive while the run goes on, and none after it stops.
	g.handleCommand(ctrl.Command{Cmd: ctrl.CmdSimStart, Src: "sim-load", Args: map[string]string{runstats.RunKey: "run-2", runstats.ProgressKey: "100ms"}})
	require.NotNil(t, g.stopProgress)
	deadline := time.Now().Add(10 * time.Second)
	for reports.count() < 3 {
		require.True(t, time.Now().Before(deadline), "no interim report arrived")
		runtime.Gosched()
	}
	g.handleCommand(ctrl.Command{Cmd: ctrl.CmdSimStop, Src: "sim-load"})
	require.Nil(t, g.stopProgress)
	total := reports.count()
	_, final, err := runstats.Decode("sim-load", reports.last(), reports.lastBody())
	require.NoError(t, err)
	require.False(t, final.Interim)
	require.Equal(t, total, reports.count(), "nothing is sent after the run stops")
}

// Without its Rack name the observer cannot say who it is, so it sends nothing
// rather than a report the controller could not attribute.
func TestNoRackNameNoReport(t *testing.T) {
	g, _, _, _ := newObserver(t, nil)
	reports := &capReports{}
	g.reports, g.rack = reports, ""
	g.handleCommand(ctrl.Command{Cmd: ctrl.CmdSimStart, Src: "sim-load", Args: map[string]string{runstats.RunKey: "run-1"}})
	g.handleCommand(ctrl.Command{Cmd: ctrl.CmdSimStop, Src: "sim-load"})
	require.Empty(t, reports.subjects)
}

func TestInitRefusesAConfigItCannotUse(t *testing.T) {
	for name, cfg := range map[string]map[string]any{
		"no correlation key": {},
		"bad ttl":            {"correlation_key": []any{"stan"}, "ttl": "soon"},
		"zero in flight":     {"correlation_key": []any{"stan"}, "max_in_flight": 0},
	} {
		g := New()
		err := g.Init(&testCtx{GearContext: sdk.NewMockGearContext(cfg), em: &capEmitter{}})
		require.Error(t, err, name)
	}
}
