// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package observer

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/jaab-tech/fluxrig/pkg/ctrl"
	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/runstats"
	"github.com/jaab-tech/fluxrig/pkg/sdk"
)

// Port names. Requests travel in → out and replies in_reply → out_reply. The
// observer never changes a message on either path.
const (
	portIn       = "in"
	portOut      = "out"
	portInReply  = "in_reply"
	portOutReply = "out_reply"
)

// Defaults, used when the configuration leaves a value unset.
const (
	defaultTTL           = 30 * time.Second
	defaultMaxInFlight   = 100000
	defaultSweepInterval = time.Second
)

// entry is what the observer keeps per request in flight: when it passed and
// which run it belongs to. Never the message.
type entry struct {
	at  time.Time
	run *run
}

// run holds the counts of one run. A run starts with the gear and again with
// every sim.start from a run controller.
type run struct {
	id         string
	controller string
	started    time.Time
	report     runstats.Report
	latency    runstats.Histogram
}

// Gear is the observer. It implements sdk.PortedGear.
type Gear struct {
	logger  *slog.Logger
	emitter sdk.PortEmitter
	name    string

	corrKey       []string
	codeField     string
	protocol      string
	ttl           time.Duration
	maxInFlight   int
	sweepInterval time.Duration
	terminate     bool

	mu       sync.Mutex
	inFlight map[string]entry
	current  *run
	// stopProgress ends the interim reports of the current run, if it asked for any.
	stopProgress func()

	cp ctrl.ControlPlane
	// reports is where run reports go, and rack the Rack this observer runs
	// on: the report subject names it, and the bus's permissions vouch for it.
	reports runstats.Publisher
	rack    string
	metrics *metrics
	stop    chan struct{}
	stopped sync.Once
	now     func() time.Time
}

// New creates an unconfigured observer.
func New() *Gear { return &Gear{now: time.Now} }

var _ sdk.PortedGear = (*Gear)(nil)

// Init reads the configuration and subscribes to the control plane, so a run
// controller can start and stop runs and receive the observer's report.
func (g *Gear) Init(ctx sdk.GearContext) error {
	g.logger = ctx.Logger().With("type", "observer")
	g.emitter = ctx.Emitter()
	g.name = ctx.GearName()
	cfg := ctx.Config()

	keys, ok := cfg["correlation_key"].([]any)
	if !ok || len(keys) == 0 {
		return fmt.Errorf("observer: correlation_key is required: the fields that pair a reply with its request")
	}
	for _, k := range keys {
		s, ok := k.(string)
		if !ok || s == "" {
			return fmt.Errorf("observer: correlation_key entries must be field names")
		}
		g.corrKey = append(g.corrKey, s)
	}
	if s, ok := cfg["code_field"].(string); ok {
		g.codeField = s
	}
	if s, ok := cfg["protocol"].(string); ok {
		g.protocol = s
	}
	var err error
	if g.ttl, err = durationOr(cfg, "ttl", defaultTTL); err != nil {
		return err
	}
	if g.sweepInterval, err = durationOr(cfg, "sweep_interval", defaultSweepInterval); err != nil {
		return err
	}
	g.maxInFlight = defaultMaxInFlight
	if v, ok := cfg["max_in_flight"]; ok {
		n, ok := toInt(v)
		if !ok || n <= 0 {
			return fmt.Errorf("observer: max_in_flight must be a positive integer")
		}
		g.maxInFlight = n
	}
	if b, ok := cfg["terminate_reply"].(bool); ok {
		g.terminate = b
	}

	g.inFlight = make(map[string]entry)
	g.current = g.newRun("", "")
	g.metrics = newMetrics(g.name)
	g.stop = make(chan struct{})

	if rn, ok := ctx.(interface{ RackName() string }); ok {
		g.rack = rn.RackName()
	}
	if b := ctx.Bus(); b != nil {
		if nc, ok := b.Core().(*nats.Conn); ok && nc != nil {
			g.reports = nc
		}
	}
	if cp, ok := ctx.ControlPlane().(ctrl.ControlPlane); ok && cp != nil {
		ch, err := cp.Subscribe(g.name)
		if err != nil {
			g.logger.Warn("observer: no control plane subscription; runs cannot be reported", "error", err)
		} else {
			g.cp = cp
			go g.controlLoop(ch)
		}
	}
	return nil
}

// Start begins the expiry sweep.
func (g *Gear) Start(_ context.Context, _ func(*fluxmsg.FluxMsg)) error {
	go g.sweepLoop()
	return nil
}

// Process treats a message as a request, for callers without ported delivery.
func (g *Gear) Process(ctx context.Context, msg *fluxmsg.FluxMsg) (*fluxmsg.FluxMsg, error) {
	return nil, g.ProcessPort(ctx, portIn, msg)
}

// ProcessPort observes the message and passes it on, unchanged.
func (g *Gear) ProcessPort(ctx context.Context, port string, msg *fluxmsg.FluxMsg) error {
	switch port {
	case portIn:
		g.observeRequest(ctx, msg)
		return g.emitter.Emit(portOut, msg)
	case portInReply:
		g.observeReply(ctx, msg)
		if g.terminate {
			return nil
		}
		return g.emitter.Emit(portOutReply, msg)
	default:
		return fmt.Errorf("observer: unexpected input port %q", port)
	}
}

// observeRequest records the request's passing. It never fails the message: a
// request the observer cannot track still goes on, and is counted.
func (g *Gear) observeRequest(ctx context.Context, msg *fluxmsg.FluxMsg) {
	key, ok := g.key(msg)
	g.mu.Lock()
	r := g.current
	r.report.Received++
	switch {
	case !ok:
		r.report.Errors++
		g.mu.Unlock()
		g.metrics.request(ctx, outcomeNoKey)
		return
	case g.has(key):
		// The first request keeps its time: a retransmission must not shorten
		// the measured round trip.
		r.report.Duplicates++
		g.mu.Unlock()
		g.metrics.request(ctx, outcomeDuplicate)
		return
	case len(g.inFlight) >= g.maxInFlight:
		r.report.Dropped++
		g.mu.Unlock()
		g.metrics.request(ctx, outcomeUntracked)
		return
	}
	g.inFlight[key] = entry{at: g.now(), run: r}
	g.mu.Unlock()
	g.metrics.request(ctx, outcomeTracked)
}

// observeReply pairs the reply with its request and records the round trip.
func (g *Gear) observeReply(ctx context.Context, msg *fluxmsg.FluxMsg) {
	key, ok := g.key(msg)
	code := g.code(msg)
	now := g.now()
	g.mu.Lock()
	if !ok {
		g.current.report.Errors++
		g.mu.Unlock()
		g.metrics.reply(ctx, outcomeNoKey)
		return
	}
	e, found := g.inFlight[key]
	if !found {
		g.current.report.Unmatched++
		g.mu.Unlock()
		g.metrics.reply(ctx, outcomeUnmatched)
		return
	}
	delete(g.inFlight, key)
	rtt := now.Sub(e.at)
	r := e.run
	r.report.Matched++
	r.latency.Observe(rtt)
	if code != "" {
		if r.report.Codes == nil {
			r.report.Codes = map[string]uint64{}
		}
		r.report.Codes[code]++
	}
	g.mu.Unlock()
	g.metrics.reply(ctx, outcomeMatched)
	g.metrics.roundTrip(ctx, rtt)
}

func (g *Gear) has(key string) bool {
	_, ok := g.inFlight[key]
	return ok
}

// key builds the correlation key with the Conductor's semantics, so the same
// correlation_key pairs the same messages in both gears.
func (g *Gear) key(msg *fluxmsg.FluxMsg) (string, bool) {
	if msg == nil || msg.Data == nil {
		return "", false
	}
	parts := make([]string, 0, len(g.corrKey))
	for _, f := range g.corrKey {
		v, ok := msg.Get(f)
		if !ok {
			return "", false
		}
		parts = append(parts, sdk.FieldToKeyPart(v))
	}
	return sdk.JoinKeys(parts...), true
}

func (g *Gear) code(msg *fluxmsg.FluxMsg) string {
	if g.codeField == "" || msg == nil {
		return ""
	}
	v, ok := msg.Get(g.codeField)
	if !ok {
		return ""
	}
	return sdk.FieldToKeyPart(v)
}

// sweepLoop expires requests whose reply did not come within the TTL. The
// count goes to the run the request belongs to.
func (g *Gear) sweepLoop() {
	t := time.NewTicker(g.sweepInterval)
	defer t.Stop()
	for {
		select {
		case <-g.stop:
			return
		case <-t.C:
			g.sweep()
		}
	}
}

func (g *Gear) sweep() {
	cutoff := g.now().Add(-g.ttl)
	expired := 0
	g.mu.Lock()
	for key, e := range g.inFlight {
		if e.at.Before(cutoff) {
			delete(g.inFlight, key)
			e.run.report.Expired++
			expired++
		}
	}
	g.mu.Unlock()
	for i := 0; i < expired; i++ {
		g.metrics.expiry(context.Background())
	}
}

func (g *Gear) newRun(id, controller string) *run {
	return &run{id: id, controller: controller, started: g.now()}
}

// controlLoop starts and stops runs. sim.start begins a run that the sender
// controls; sim.stop ends it and sends the report to the sender.
func (g *Gear) controlLoop(ch <-chan ctrl.Command) {
	for cmd := range ch {
		g.handleCommand(cmd)
	}
}

func (g *Gear) handleCommand(cmd ctrl.Command) {
	switch cmd.Cmd {
	case ctrl.CmdSimStart:
		g.endProgress()
		g.mu.Lock()
		g.current = g.newRun(cmd.Args[runstats.RunKey], cmd.Src)
		r := g.current
		g.mu.Unlock()
		// A controller that wants to follow the run asks for interim reports.
		if every := runstats.ProgressEvery(cmd.Args); every > 0 && cmd.Src != "" {
			stop := runstats.Every(every, func() { g.reportInterim(r) })
			g.mu.Lock()
			g.stopProgress = stop
			g.mu.Unlock()
		}
	case ctrl.CmdSimStop:
		g.endProgress()
		g.report(cmd.Src)
	}
}

// endProgress stops the interim reports of the run that was going.
func (g *Gear) endProgress() {
	g.mu.Lock()
	stop := g.stopProgress
	g.stopProgress = nil
	g.mu.Unlock()
	if stop != nil {
		stop()
	}
}

// reportInterim sends the counts of run r so far, and goes on counting. A run
// that is no longer the current one sends nothing.
func (g *Gear) reportInterim(r *run) {
	g.mu.Lock()
	if g.current != r {
		g.mu.Unlock()
		return
	}
	rep := g.snapshotLocked(r)
	rep.Interim = true
	to := r.controller
	g.mu.Unlock()
	if to == "" || g.reports == nil || g.rack == "" {
		return
	}
	if err := runstats.Send(g.reports, to, g.rack, rep); err != nil {
		g.logger.Warn("observer: cannot send an interim report", "controller", to, "error", err)
	}
}

// snapshotLocked copies the counts of run r as they stand. The caller holds mu.
// Requests of the run still waiting are in flight, not expired.
func (g *Gear) snapshotLocked(r *run) runstats.Report {
	rep := r.report
	rep.Gear = g.name
	rep.Role = runstats.RoleObserver
	rep.Protocol = g.protocol
	rep.RunID = r.id
	rep.StartedAt = r.started.UnixNano()
	rep.StoppedAt = g.now().UnixNano()
	for _, e := range g.inFlight {
		if e.run == r {
			rep.InFlight++
		}
	}
	if len(r.report.Codes) > 0 {
		rep.Codes = make(map[string]uint64, len(r.report.Codes))
		for k, v := range r.report.Codes {
			rep.Codes[k] = v
		}
	}
	h := r.latency
	rep.Latency = &h
	return rep
}

// report snapshots the current run and sends it to the controller. Requests of
// the run still waiting are reported as in flight, not as expired: the run
// ended before their TTL did.
func (g *Gear) report(to string) {
	g.mu.Lock()
	r := g.current
	rep := g.snapshotLocked(r)
	// Counting goes on into a fresh run, so the report just taken stays final.
	g.current = g.newRun("", "")
	g.mu.Unlock()

	if to == "" {
		return
	}
	if g.reports == nil || g.rack == "" {
		g.logger.Warn("observer: no bus connection or Rack name; the run report is not sent", "controller", to)
		return
	}
	if err := runstats.Send(g.reports, to, g.rack, rep); err != nil {
		g.logger.Warn("observer: cannot send the run report", "controller", to, "error", err)
	}
}

// Drain has nothing to flush: the observer holds no message.
func (g *Gear) Drain(context.Context) error { return nil }

// Stop ends the expiry sweep. Idempotent.
func (g *Gear) Stop() error {
	if g.stop != nil {
		g.stopped.Do(func() { close(g.stop) })
	}
	return nil
}

func durationOr(cfg map[string]any, key string, def time.Duration) (time.Duration, error) {
	raw, ok := cfg[key]
	if !ok {
		return def, nil
	}
	s, ok := raw.(string)
	if !ok {
		return 0, fmt.Errorf("observer: %s must be a duration string", key)
	}
	d, err := time.ParseDuration(s)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("observer: %s must be a positive duration, got %q", key, s)
	}
	return d, nil
}

func toInt(v any) (int, bool) {
	switch n := v.(type) {
	case int:
		return n, true
	case int64:
		return int(n), true
	case float64:
		if n == float64(int(n)) {
			return int(n), true
		}
	}
	return 0, false
}
