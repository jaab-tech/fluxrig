// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/jaab-tech/fluxrig/pkg/bus"
	"github.com/jaab-tech/fluxrig/pkg/ctrl"
	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/gears"
	"github.com/jaab-tech/fluxrig/pkg/idgen"
	"github.com/jaab-tech/fluxrig/pkg/logger"
	"github.com/jaab-tech/fluxrig/pkg/manager"
	"github.com/jaab-tech/fluxrig/pkg/registry"
	"github.com/jaab-tech/fluxrig/pkg/sdk"
	"github.com/jaab-tech/fluxrig/pkg/tap"
	"github.com/jaab-tech/fluxrig/pkg/telemetry"
)

// defaultStopQuiesce is the default of rack.stop_quiesce_timeout: how long
// stopAll waits for the hot lane to drain before it unsubscribes and stops
// every gear. Past it, stopAll proceeds anyway rather than wedging
// ApplyScenario or Shutdown over gears that never stop producing.
const defaultStopQuiesce = 5 * time.Second

// Manager orchestrates the lifecycle of Gears on a Rack.
type Manager struct {
	bus                bus.Bus // always a *busRef, so the bus can be replaced under the gears
	busRef             *busRef
	control            *ctrl.LateControlPlane // the control plane every gear holds; its connection can come late
	idGen              *idgen.IDGenerator     // Wrapper that satisfies sdk.IDGenerator
	mgr                manager.Manager        // Spec/Scenario Manager
	factory            *gears.Factory
	machineID          uuid.UUID
	rackName           string
	timeout            time.Duration
	convergenceTimeout time.Duration
	handshakeInterval  time.Duration
	stopQuiesce        time.Duration // rack.stop_quiesce_timeout; 0 takes defaultStopQuiesce

	activeGears map[string]sdk.NativeGear
	gearPorts   map[string]map[string]uuid.UUID // gear -> port -> entityID
	gearIDs     map[string]uuid.UUID            // gear -> entityID
	activeSubs  []bus.Subscription
	// hotWires are the bus wires of the scenario being applied that have
	// not delivered anything yet, by consumer name.
	hotWires      map[string]*hotSignal
	eventAckWait  time.Duration
	lane          *localLane      // the hot lane: wires inside this Rack, through memory
	busSubjects   map[string]bool // subjects that are also published to the bus; guarded by portsMu
	trace         bool
	debug         bool
	clusterPubKey []byte
	mu            sync.Mutex
	portsMu       sync.RWMutex // guards lazy port-ID assignment in gearPorts (emit hot path)
	outbox        *outbox      // bus-bound emissions parked while the bus is down

	// taps copy the messages of a gear while somebody looks (rack.tap). tapSub
	// answers the tap requests; tapMu guards it across bus replacements.
	taps   atomic.Pointer[tap.Rack]
	keeper atomic.Pointer[tap.Keeper] // sends the tap records to store
	tapMu  sync.Mutex
	tapSub *nats.Subscription

	eventRetrying atomic.Bool   // a loop retries the parked events
	closing       chan struct{} // closed by Shutdown, ends that loop
	closeOnce     sync.Once

	// gate holds what the bus wires of the running scenario receive before
	// its gears start.
	gate *startGate

	// slots hold each gear of the running scenario for an operator to pause,
	// resume, restart or inject into (gearctl). runCtx is what its gears
	// started with. ctlSub answers the gear requests; ctlMu guards it across
	// bus replacements.
	slots  map[string]*gearSlot
	runCtx context.Context
	ctlMu  sync.Mutex
	ctlSub *nats.Subscription
}

func NewManager(machineID uuid.UUID, name string, b bus.Bus, ig *idgen.IDGenerator, specMgr manager.Manager, opTimeout, convTimeout, handshakeInterval time.Duration, trace, debug bool, clusterPubKey []byte) *Manager {
	ref := newBusRef(b)
	m := &Manager{
		bus:                ref,
		busRef:             ref,
		control:            ctrl.NewLateControlPlane(),
		idGen:              ig,
		mgr:                specMgr,
		factory:            gears.NewFactory(),
		machineID:          machineID,
		rackName:           name,
		timeout:            opTimeout,
		convergenceTimeout: convTimeout,
		handshakeInterval:  handshakeInterval,
		trace:              trace,
		debug:              debug,
		clusterPubKey:      clusterPubKey,
		activeGears:        make(map[string]sdk.NativeGear),
		slots:              make(map[string]*gearSlot),
		gearPorts:          make(map[string]map[string]uuid.UUID),
		gearIDs:            make(map[string]uuid.UUID),
		hotWires:           make(map[string]*hotSignal),
		busSubjects:        make(map[string]bool),
		outbox:             newOutbox(0, 0),
	}
	m.outbox.sendEvent = m.bus.PublishRaw
	m.outbox.sendEvents = func(ctx context.Context, subject string, msgs []bus.RawMessage) (int, error) {
		return bus.PublishRawBatch(ctx, m.bus, subject, msgs)
	}
	m.closing = make(chan struct{})
	m.lane = newLocalLane(0, 0, m.logger)
	return m
}

// SetOutboxConfig caps how many bus-bound emissions wait in memory while the
// bus is down, sets how many times the drain tries each one before it moves
// on, and sets the drain order (OutboxOrderSubject or OutboxOrderNone).
// Non-positive values and an empty order select the defaults. An unknown
// order is an error and changes nothing. It applies immediately: the outbox
// is drained and recreated only by parking, never by configuration.
func (m *Manager) SetOutboxConfig(maxMessages, drainRetries int, order string) error {
	if err := ValidateOutboxOrder(order); err != nil {
		return err
	}
	if maxMessages <= 0 {
		maxMessages = defaultOutboxMaxMessages
	}
	if drainRetries <= 0 {
		drainRetries = defaultOutboxDrainRetries
	}
	if order == "" {
		order = defaultOutboxOrder
	}
	m.outbox.mu.Lock()
	defer m.outbox.mu.Unlock()
	m.outbox.max = maxMessages
	m.outbox.retries = drainRetries
	m.outbox.ordered = order == OutboxOrderSubject
	return nil
}

// SetOutboxBackpressure sets how long a live emission waits for its subject's
// parked backlog to clear while the bus is up, before it parks behind it.
// Zero parks at once; a negative value selects the default.
func (m *Manager) SetOutboxBackpressure(wait time.Duration) {
	if wait < 0 {
		wait = defaultOutboxBackpressure
	}
	m.outbox.mu.Lock()
	m.outbox.wait = wait
	m.outbox.mu.Unlock()
}

// kickDrain starts an outbox drain in the background. A drain already running
// makes it a no-op, so an emission path can call it freely.
func (m *Manager) kickDrain(quiet bool) {
	// The drain is marked as running before its goroutine starts, so an
	// emission right after SetBus waits for it rather than parking.
	if !m.outbox.beginDrain(quiet) {
		return
	}
	go m.outbox.runDrain(context.Background(), m.bus.Publish, m.logger, quiet)
}

// SetBus replaces the bus under the gears that are already running. A Rack that
// started without the Mixer runs a scenario on a bus that never connected; when the
// Mixer returns and the Rack has a connected bus it hands it over here, and the
// gears use it from then on without being started again. The control plane the
// gears hold is bound to the new connection, so the commands the Mixer sends reach
// them too. A non-nil bus also starts the outbox drain: whatever was parked
// while the bus was down is forwarded now, in the order rack.outbox_order sets.
func (m *Manager) SetBus(b bus.Bus) {
	m.busRef.set(b)
	m.bindControlPlane()
	if b != nil {
		m.kickDrain(false)
	}
}

// SameIdentity reports whether the Manager was built for this machine, name and Mixer
// key. A Rack that rejoins the Mixer keeps its Manager, and its running gears, when it
// is.
func (m *Manager) SameIdentity(machineID uuid.UUID, name string, clusterPubKey []byte) bool {
	return m.machineID == machineID && m.rackName == name && bytes.Equal(m.clusterPubKey, clusterPubKey)
}

// bindControlPlane gives the control plane every gear holds the bus connection, when
// the bus has one.
func (m *Manager) bindControlPlane() {
	if conn, ok := m.bus.Core().(*nats.Conn); ok && conn != nil {
		m.control.Bind(conn)
	}
	m.bindTaps()
	m.bindGearCtl()
}

// SetEventAckWait sets the ack wait of the event readers of the gears it
// starts from now on (snake.ack_wait).
func (m *Manager) SetEventAckWait(d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.eventAckWait = d
}

// SetLaneConfig sets the queue size of each hot lane wire and how long a gear that
// emits waits for room in a full queue. A value that is not positive selects the
// default. It applies to the wires made by the next ApplyScenario.
func (m *Manager) SetLaneConfig(queueSize int, sendTimeout time.Duration) {
	m.lane.configure(queueSize, sendTimeout)
}

// SetStopConfig sets how long a reload or a shutdown waits for the hot lane to
// empty (rack.stop_quiesce_timeout) and how long removing a wire waits for a
// handler that is still running (rack.handler_stop_wait). A value that is not
// positive selects the default.
func (m *Manager) SetStopConfig(quiesce, handlerWait time.Duration) {
	m.mu.Lock()
	m.stopQuiesce = quiesce
	m.mu.Unlock()
	m.lane.setUnsubscribeWait(handlerWait)
}

// SetControlQueueSize sets how many commands each gear holds before it reads
// them (rack.control_queue_size), for the gears started from now on.
func (m *Manager) SetControlQueueSize(n int) {
	m.control.SetQueueSize(n)
}

// Start initiates the active lifecycle of the data-plane.
func (m *Manager) Start() error {
	// For now, Start is a placeholder as the heavy lifting is handled by ApplyScenario
	// and waitForConvergence during the Relentless Handshake.
	return nil
}

// logger returns the current OTel-connected logger for the runtime component.
// Uses slog.Default() dynamically to ensure logs go to the current provider
// even after UpdateIdentity reinitializes telemetry.
// Does NOT set entity type - inherits RACK from slog.Default().
// Source file runtime.go:XX identifies code location.
func (m *Manager) logger() *slog.Logger {
	return slog.Default().With("component", "RACK")
}

// portEmitter is the per-gear sdk.PortEmitter handed to a gear via GearContext.
// It binds a gear name to the manager's single emit path.
type portEmitter struct {
	m    *Manager
	gear string
}

// Emit sends msg out of the named port and surfaces a publish failure to the
// caller (per the sdk.PortEmitter contract), while never surfacing a panic:
// the emit path is recover-guarded in publishPort.
func (e *portEmitter) Emit(port string, msg *fluxmsg.FluxMsg) error {
	if port == "" {
		return fmt.Errorf("emit: empty port for gear %s", e.gear)
	}
	return e.m.publishPort(context.Background(), e.gear, port, msg)
}

// gearID returns a gear's entity ID under portsMu. The emit path and the
// subscribe handler call this concurrently with ApplyScenario/stopAll, which
// reassign gearIDs; portsMu (not m.mu) is the single guard for gearIDs and
// gearPorts, so all readers and writers must go through it.
func (m *Manager) gearID(gearName string) uuid.UUID {
	m.portsMu.RLock()
	defer m.portsMu.RUnlock()
	return m.gearIDs[gearName]
}

// portID returns the entity ID for a gear's port, lazily assigning one for
// named ports the Mixer did not pre-register (only in/out come pre-assigned).
// Guarded by portsMu because gears emit concurrently.
func (m *Manager) portID(gearName, port string) uuid.UUID {
	m.portsMu.RLock()
	if ports, ok := m.gearPorts[gearName]; ok {
		if id, ok := ports[port]; ok {
			m.portsMu.RUnlock()
			return id
		}
	}
	m.portsMu.RUnlock()

	m.portsMu.Lock()
	defer m.portsMu.Unlock()
	ports, ok := m.gearPorts[gearName]
	if !ok {
		ports = make(map[string]uuid.UUID)
		m.gearPorts[gearName] = ports
	}
	if id, ok := ports[port]; ok { // re-check after upgrading the lock
		return id
	}
	etype := idgen.EntityPortOutput
	if port == "in" || strings.HasPrefix(port, "in_") {
		etype = idgen.EntityPortInput
	}
	id := m.idGen.NextEntityID(etype)
	ports[port] = id
	return id
}

// publishPort is the single emit path for a gear's named output port. It is
// recover-guarded, nil-safe, hop-stamped and instrumented, and builds the
// subject flux.msg.<rack>.<gear>.<port>. `port` is a full port name such as
// "out", "out_scheme_a" or "error".
func (m *Manager) publishPort(ctx context.Context, gearName, port string, msg *fluxmsg.FluxMsg) (err error) {
	defer func() {
		if r := recover(); r != nil {
			m.logger().Error("gear emit panic recovered", "gear", gearName, "port", port, "panic", r)
			if tm := telemetry.GetMetrics(); tm != nil {
				tm.GearErrors.Add(context.Background(), 1,
					metric.WithAttributes(attribute.String("gear", gearName)))
			}
			err = fmt.Errorf("emit panic on %s.%s: %v", gearName, port, r)
		}
	}()

	if msg == nil {
		m.logger().Error("gear emitted a nil message; dropping", "gear", gearName, "port", port)
		return fmt.Errorf("emit: nil message on %s.%s", gearName, port)
	}

	// Clone before mutating: msg is the caller's object, and this function used
	// to set FluxID and append a hop on it directly. A gear that emits the same
	// message to more than one port, or retries an emission with the message it
	// still holds, raced (or at best cross-contaminated the audit trail of) every
	// concurrent or later call sharing that pointer. The clone is shallow except
	// for Path: Metadata and Data are not mutated here, but Path's backing array
	// would otherwise still be shared with the original via append's aliasing.
	clone := *msg
	clone.Path = append([]*fluxmsg.Hop(nil), msg.Path...)
	msg = &clone

	if msg.FluxID == uuid.Nil {
		if id, e := m.idGen.NextFluxID(); e == nil {
			msg.FluxID = id
		}
	}
	m.observeTap(gearName, port, tap.Out, msg)

	subject := fmt.Sprintf("flux.msg.%s.%s.%s", m.rackName, gearName, port)
	msg.Path = append(msg.Path, &fluxmsg.Hop{
		GearID: m.gearID(gearName),
		PortID: m.portID(gearName, port),
		TSNano: time.Now().UnixNano(),
	})

	if tm := telemetry.GetMetrics(); tm != nil {
		// flux.id must travel with flux.name: without it the record
		// lands on the rack's entity ID under the gear's name, and
		// first-writer-wins keeps the rack's own entity out of the
		// cache forever (the messages_in site below already does this).
		tm.GearMessagesOut.Add(ctx, 1, metric.WithAttributes(
			attribute.String("gear", gearName),
			attribute.String("flux.id", m.gearID(gearName).String()),
			attribute.String("flux.name", gearName),
		))
		// The same emission, on the port it leaves by.
		tm.PortMessagesOut.Add(ctx, 1, metric.WithAttributes(
			attribute.String("gear", gearName),
			attribute.String("port", port),
			attribute.String("flux.id", m.portID(gearName, port).String()),
			attribute.String("flux.name", registry.PortEntityName(gearName, port)),
		))
	}

	tracer := otel.GetTracerProvider().Tracer("fluxrig/runtime")
	emitCtx, span := tracer.Start(ctx, fmt.Sprintf("gear_output %s", gearName),
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("gear.name", gearName),
			attribute.String("messaging.system", "nats"),
			attribute.String("messaging.destination", subject),
		),
	)
	defer span.End()

	// Inside the Rack the message goes through memory. It goes to the bus as well only
	// when something outside this Rack's memory consumes it: a gear on another Rack, or
	// a wire that asked for the guaranteed lane. Nothing else is stored or sent.
	delivered, lerr := m.lane.publish(emitCtx, subject, msg)
	if lerr != nil {
		m.logger().Error("emit failed", "gear", gearName, "port", port, "error", lerr)
		span.SetStatus(codes.Error, "")
		if tm := telemetry.GetMetrics(); tm != nil {
			tm.GearErrors.Add(context.Background(), 1,
				metric.WithAttributes(attribute.String("gear", gearName)))
		}
		return fmt.Errorf("emit %s.%s: %w", gearName, port, lerr)
	}
	if !m.publishesToBus(subject) {
		if delivered == 0 {
			m.logger().Debug("emission has no consumer, dropped", "gear", gearName, "port", port)
		}
		return nil
	}

	// With subject order, an emission on a subject that still has parked
	// messages queues behind them: sent now, it would reach the bus first.
	// While the bus is up and the drain is moving, it first waits (bounded)
	// for the backlog to clear, so it can go straight to the bus instead of
	// growing a queue the cap would trim.
	m.outbox.waitClear(emitCtx, subject)
	if m.outbox.parkIfHeld(subject, msg) {
		m.kickDrain(true)
		return nil
	}

	if perr := m.bus.Publish(emitCtx, subject, msg); perr != nil {
		// The bus leg failed. If there was never a bus, the emission had no
		// bus leg at all and the error stands. Otherwise the message is
		// parked in the outbox and forwarded when the bus returns, and the
		// emission reports success: the gear's job is done once the message
		// is accepted for delivery, on the lane now and on the bus later.
		if errors.Is(perr, errNoBus) {
			m.logger().Error("emit failed", "gear", gearName, "port", port, "error", perr)
			if tm := telemetry.GetMetrics(); tm != nil {
				tm.GearErrors.Add(context.Background(), 1,
					metric.WithAttributes(attribute.String("gear", gearName)))
			}
			return fmt.Errorf("emit %s.%s: %w", gearName, port, perr)
		}
		if errors.Is(perr, bus.ErrInvalidMessage) {
			// The bus never takes this message, so it is not parked. When a
			// gear of this Rack has it already the emission stands: a gear
			// that sends it again would only repeat it there.
			m.logger().Error("the bus cannot take this message, the gears of other Racks and guaranteed wires do not get it",
				"gear", gearName, "port", port, "flux_id", msg.FluxID.String(), "local_gears", delivered, "error", perr)
			span.SetStatus(codes.Error, "")
			if tm := telemetry.GetMetrics(); tm != nil {
				tm.GearErrors.Add(context.Background(), 1,
					metric.WithAttributes(attribute.String("gear", gearName)))
			}
			if delivered > 0 {
				return nil
			}
			return fmt.Errorf("emit %s.%s: %w", gearName, port, perr)
		}
		m.logger().Warn("bus publish failed, parking emission for forward on rejoin",
			"gear", gearName, "port", port, "subject", subject, "error", perr)
		m.outbox.park(subject, msg)
		return nil
	}
	// The bus took this one, so it is up. Anything parked while it was down
	// goes now, without waiting for a SetBus that a reconnect inside the bus
	// never makes.
	if m.outbox.len() > 0 {
		m.kickDrain(true)
	}
	return nil
}

// publishEvent sends a durable event to the bus, or parks it when the bus does
// not take it. Unlike a message it parks with no bus at all: a Rack that started
// without the Mixer still owes the event, and it leaves on the next SetBus. It
// returns an error only when the event is lost, because the outbox has no room.
func (m *Manager) publishEvent(ctx context.Context, subject string, data []byte, id uuid.UUID) error {
	ev := &outboxEvent{data: data, id: id}
	m.outbox.waitClear(ctx, subject)
	if held, parked := m.outbox.parkEventIfHeld(subject, ev); held {
		m.kickDrain(true)
		if !parked {
			return errOutboxFull
		}
		return nil
	}
	if err := m.bus.PublishRaw(ctx, subject, data, id); err != nil {
		if !m.outbox.parkEvent(subject, ev) {
			return fmt.Errorf("%w: %w", errOutboxFull, err)
		}
		m.logger().Warn("bus publish failed, parking event for forward on rejoin",
			"subject", subject, "error", err)
		m.retryParkedEvents()
		return nil
	}
	if m.outbox.len() > 0 {
		m.kickDrain(true)
	}
	return nil
}

// publishEvents sends events of one subject in one batch, or parks them when
// the bus does not take them, as publishEvent does for one. What the bus did
// not take is parked in order, behind nothing it took after it: a resend of a
// stored event is harmless, as each carries its ID.
func (m *Manager) publishEvents(ctx context.Context, subject string, evs []sdk.RawEvent) error {
	if len(evs) == 0 {
		return nil
	}
	m.outbox.waitClear(ctx, subject)
	items := make([]*outboxEvent, len(evs))
	for i, e := range evs {
		items[i] = &outboxEvent{data: e.Data, id: e.ID}
	}
	// One decision: either everything queues behind the backlog (or a batch
	// already in flight on this subject), or this batch reserves the direct
	// send. A concurrent live emission then parks behind the reservation
	// instead of publishing direct and overtaking the suffix parked below.
	if !m.outbox.tryDirect(subject) {
		lost := 0
		for _, ev := range items {
			if !m.outbox.parkEvent(subject, ev) {
				lost++
			}
		}
		m.kickDrain(true)
		if lost > 0 {
			return fmt.Errorf("%w: %d event(s)", errOutboxFull, lost)
		}
		return nil
	}
	msgs := make([]bus.RawMessage, len(evs))
	for i, e := range evs {
		msgs[i] = bus.RawMessage{Data: e.Data, ID: e.ID}
	}
	sent, err := bus.PublishRawBatch(ctx, m.bus, subject, msgs)
	m.outbox.endDirect(subject)
	if err != nil {
		lost := 0
		for _, ev := range items[sent:] {
			if !m.outbox.parkEvent(subject, ev) {
				lost++
			}
		}
		m.logger().Warn("bus publish failed, parking events for forward on rejoin",
			"subject", subject, "parked", len(items)-sent-lost, "error", err)
		m.retryParkedEvents()
		if lost > 0 {
			return fmt.Errorf("%w: %d event(s): %w", errOutboxFull, lost, err)
		}
		return nil
	}
	if m.outbox.len() > 0 {
		m.kickDrain(true)
	}
	return nil
}

// errOutboxFull reports an event that found no room in the outbox.
var errOutboxFull = errors.New("outbox full")

// retryParkedEvents starts the loop that retries parked events, unless it runs.
// The loop ends when no event is parked, or at Shutdown, which makes its own
// bounded attempt.
func (m *Manager) retryParkedEvents() {
	if !m.eventRetrying.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer m.eventRetrying.Store(false)
		ticker := time.NewTicker(outboxEventRetry)
		defer ticker.Stop()
		for {
			select {
			case <-m.closing:
				return
			case <-ticker.C:
			}
			if !m.outbox.hasEvents() {
				return
			}
			m.kickDrain(true)
		}
	}()
}

// publishesToBus reports whether an emission on subject must also go to the bus.
func (m *Manager) publishesToBus(subject string) bool {
	m.portsMu.RLock()
	defer m.portsMu.RUnlock()
	return m.busSubjects[subject]
}

// GearContextImpl implements sdk.GearContext
type GearContextImpl struct {
	ctx           context.Context
	cfg           map[string]any
	name          string
	machineID     uuid.UUID
	logger        *slog.Logger
	idGen         sdk.IDGenerator
	bus           bus.Bus
	mgr           manager.Manager
	ctrl          ctrl.ControlPlane
	clusterPubKey []byte
	emitter       sdk.PortEmitter
	bindings      map[string]sdk.PortBinding
	rackName      string
	gearDeploy    map[string]string
	events        func(ctx context.Context, subject string, data []byte, id uuid.UUID) error
	eventAckWait  time.Duration
	eventsBatch   func(ctx context.Context, subject string, evs []sdk.RawEvent) error
}

func (g *GearContextImpl) Context() context.Context { return g.ctx }
func (g *GearContextImpl) Emitter() sdk.PortEmitter { return g.emitter }

// Bindings implements sdk.BindingsProvider: the resolved terminus of each of
// this gear's output ports, from the activation-time wire-graph walk.
func (g *GearContextImpl) Bindings() map[string]sdk.PortBinding { return g.bindings }
func (g *GearContextImpl) Config() map[string]any               { return g.cfg }
func (g *GearContextImpl) GearName() string                     { return g.name }
func (g *GearContextImpl) MachineID() uuid.UUID                 { return g.machineID }
func (g *GearContextImpl) Logger() *slog.Logger                 { return g.logger }
func (g *GearContextImpl) IDGen() sdk.IDGenerator               { return g.idGen }
func (g *GearContextImpl) Bus() bus.Bus                         { return g.bus }
func (g *GearContextImpl) Manager() manager.Manager             { return g.mgr }
func (g *GearContextImpl) ControlPlane() any                    { return g.ctrl }
func (g *GearContextImpl) ClusterPublicKey() []byte             { return g.clusterPubKey }

// PublishEvents implements sdk.EventBatchPublisher.
func (g *GearContextImpl) PublishEvents(ctx context.Context, subject string, evs []sdk.RawEvent) error {
	if g.eventsBatch == nil {
		return errors.New("runtime: this context cannot publish events")
	}
	return g.eventsBatch(ctx, subject, evs)
}

// EventAckWait implements sdk.EventAckWaiter.
func (g *GearContextImpl) EventAckWait() time.Duration { return g.eventAckWait }

// RackName implements sdk.EventProvider.
func (g *GearContextImpl) RackName() string { return g.rackName }

// GearRack implements sdk.EventProvider.
func (g *GearContextImpl) GearRack(gear string) string {
	if rack := g.gearDeploy[gear]; rack != "" {
		return rack
	}
	return g.rackName
}

// PublishEvent implements sdk.EventProvider.
func (g *GearContextImpl) PublishEvent(ctx context.Context, subject string, data []byte, id uuid.UUID) error {
	return g.events(ctx, subject, data, id)
}

// ApplyScenario diffs and applies the scenario.
func (m *Manager) ApplyScenario(ctx context.Context, sc *registry.Scenario) error {
	return m.ApplyScenarioAt(ctx, sc, time.Time{})
}

// ApplyScenarioAt applies sc as an activation made at activatedAt. Each wire
// on the bus reads through a durable consumer of its own, which keeps its
// place while the Rack reloads or restarts. A wire whose consumer does not
// exist yet starts at activatedAt, so what a gear on another Rack sent after
// the activation and before this Rack subscribed is delivered. A zero
// activatedAt starts such a wire at new messages, as ApplyScenario does.
func (m *Manager) ApplyScenarioAt(ctx context.Context, sc *registry.Scenario, activatedAt time.Time) (err error) {
	m.mu.Lock()
	locked := true
	defer func() {
		if locked {
			m.mu.Unlock()
		}
	}()

	// Transactional cleanup: if we fail mid-way, ensure we don't leave partial state
	defer func() {
		if err != nil {
			// We need to ensure we have the lock for stopAll if it was released during convergence
			if !locked {
				m.mu.Lock()
				locked = true
			}
			m.logger().Warn("ApplyScenario failed, performing transactional cleanup", "error", err)
			m.stopAll()
		}
	}()

	m.logger().Info("applying scenario", "name", sc.Meta.Name, "version", sc.Meta.Version)

	// 1. Stop Existing
	m.stopAll()
	// The records name the scenario as the content store does, so a record
	// leads to the bytes that ran. Set before a gear of sc starts.
	m.taps.Load().SetScenarioURN(scenarioURN(sc))

	// 1b. Build Gear Deployment Map (name -> rack) for global wire resolution
	gearDeploy := deployMap(sc)

	// Which subjects a gear of this Rack emits on also go to the bus.
	m.portsMu.Lock()
	m.busSubjects = busEmitSubjects(sc, m.rackName, gearDeploy)
	m.portsMu.Unlock()

	// 1c. Resolve port termini (static walk over the wire graph) so gears can
	// bind availability sensing to the right signal source via their context.
	portBindings := computeBindings(sc, m.rackName, gearDeploy, func(gearType string) sdk.TerminusKind {
		man, _ := m.factory.Manifest(gearType)
		return man.Terminus
	})

	// 2. Identify Gears for this Rack
	for _, gSpec := range sc.Gears {
		target, _ := gSpec.Deploy.(string)
		if target != "" && target != m.rackName {
			continue
		}

		// 3. Create Gear
		var gear sdk.NativeGear
		gear, err = m.factory.Create(gSpec.Type)
		if err != nil {
			return fmt.Errorf("create gear %s error: %w", gSpec.Name, err)
		}

		// Validate the gear config against its manifest schema, so
		// a bad value or a missing required field fails activation here rather
		// than misbehaving at runtime.
		if err = m.factory.ValidateConfig(gSpec.Type, gSpec.Config); err != nil {
			return fmt.Errorf("gear %s: %w", gSpec.Name, err)
		}

		// 3b. Generate Port IDs (Implicit In/Out for Phase 3)
		var inID, outID uuid.UUID

		if gSpec.Ports != nil {
			// Use IDs assigned by Mixer
			if id, ok := gSpec.Ports["in"]; ok {
				inID = id
			}
			if id, ok := gSpec.Ports["out"]; ok {
				outID = id
			}
		}

		// Fallback for missing IDs (should not happen if from Mixer)
		if inID == uuid.Nil {
			inID = m.idGen.NextEntityID(idgen.EntityPortInput)
		}
		if outID == uuid.Nil {
			outID = m.idGen.NextEntityID(idgen.EntityPortOutput)
		}

		// 3c. Generate or Use Gear ID (Prefer Spec ID if from Mixer)
		var gearID uuid.UUID
		if gSpec.ID != uuid.Nil {
			gearID = gSpec.ID
		} else {
			gearID = m.idGen.NextEntityID(idgen.EntityGear)
		}

		// gearPorts/gearIDs are read on the emit path and the subscribe
		// handler without m.mu, so mutate them under portsMu (their sole guard).
		// Every port the Mixer assigned keeps its ID: the ports the wires use
		// are registered with in and out, so their metrics land on the same
		// entity on every Rack and across restarts.
		ports := map[string]uuid.UUID{"in": inID, "out": outID}
		for name, id := range gSpec.Ports {
			if id != uuid.Nil {
				ports[name] = id
			}
		}
		m.portsMu.Lock()
		m.gearPorts[gSpec.Name] = ports
		m.gearIDs[gSpec.Name] = gearID
		m.portsMu.Unlock()

		// 4. Init Gear
		gCtx := &GearContextImpl{
			ctx:           ctx,
			cfg:           gSpec.Config,
			name:          gSpec.Name,
			machineID:     m.machineID,
			logger:        logger.WithComponent(m.logger(), logger.TypeGear, gSpec.Name),
			idGen:         m.idGen,
			bus:           m.bus,
			mgr:           m.mgr,
			clusterPubKey: m.clusterPubKey,
			emitter:       &portEmitter{m: m, gear: gSpec.Name},
			bindings:      portBindings[gSpec.Name],
			rackName:      m.rackName,
			gearDeploy:    gearDeploy,
			events:        m.publishEvent,
			eventAckWait:  m.eventAckWait,
			eventsBatch:   m.publishEvents,
		}

		// Every gear holds the same control plane. It is bound to the bus connection when
		// there is one, and carries commands in memory between the gears of this Rack
		// until there is.
		m.bindControlPlane()
		gCtx.ctrl = m.control

		if err = gear.Init(gCtx); err != nil {
			return fmt.Errorf("init gear %s error: %w", gSpec.Name, err)
		}

		m.activeGears[gSpec.Name] = gear
		m.slots[gSpec.Name] = newGearSlot(gSpec.Name, gSpec.Type, gCtx, gear)
	}

	// 5. Wire Up (Subscriptions)
	gate := &startGate{}
	m.gate = gate
	for _, wire := range sc.Wires {
		toRack, toGear, toPort := parsePortRef(wire.To)

		// An explicit destination rack (rack.gear.port) that is not this rack
		// belongs to another rack's activation.
		if toRack != "" && toRack != m.rackName {
			continue
		}
		targetGear, check := m.activeGears[toGear]
		if !check {
			continue
		}

		// Resolve the input port. Default to "in" when the wire omits it.
		// A PortedGear accepts any named input port and is told the
		// arrival port. A plain gear cannot distinguish inputs, so wiring a
		// role-bearing named input (in_<role>, e.g. in_reply) to one is an
		// ACTIVATION ERROR rather than a silent reroute to "in", which used to
		// mask mis-wired scenarios. Plain "in"/"out" endpoints are unchanged.
		inPort := toPort
		if inPort == "" {
			inPort = "in"
		}
		_, isPorted := targetGear.(sdk.PortedGear)
		if !isPorted && strings.HasPrefix(inPort, "in_") {
			return fmt.Errorf("wire %s -> %s: gear %q (%T) is not a multi-port gear and cannot receive on named input port %q",
				wire.From, wire.To, toGear, targetGear, inPort)
		}
		portID := m.portID(toGear, inPort)

		// Resolve the 'From' endpoint. An explicit rack (rack.gear.port) wins;
		// otherwise the gear's deploy target; otherwise the local rack. The
		// subject is always the three-level flux.msg.<rack>.<gear>.<port>.
		fromRack, fromGear, fromPort := parsePortRef(wire.From)
		sourceRack := fromRack
		if sourceRack == "" {
			sourceRack = gearDeploy[fromGear]
		}
		if sourceRack == "" {
			sourceRack = m.rackName
		}

		subject := fmt.Sprintf("flux.msg.%s.%s.%s", sourceRack, fromGear, fromPort)

		// The telemetry of the input port and of the wire. A message is counted
		// on a wire where it is delivered, so a wire between two Racks is
		// counted once. A wire with no ID (a scenario that did not come from a
		// Mixer) has no entity of its own and is not counted.
		portAttrs := metric.WithAttributes(
			attribute.String("gear", toGear),
			attribute.String("port", inPort),
			attribute.String("flux.id", portID.String()),
			attribute.String("flux.name", registry.PortEntityName(toGear, inPort)),
		)
		var wireAttrs metric.MeasurementOption
		if wire.ID != uuid.Nil {
			wireAttrs = metric.WithAttributes(
				attribute.String("flux.id", wire.ID.String()),
				attribute.String("flux.name", registry.WireEntityName(fromGear, fromPort, toGear, inPort)),
			)
		}

		// Determine Wire Label (ID vs Name)
		wireLabel := fmt.Sprintf("%s -> %s", wire.From, wire.To)
		if wire.ID != uuid.Nil {
			wireLabel = fmt.Sprintf("%x", wire.ID)
		}

		// deliver hands one message to the gear that runs now, and waits while
		// an operator holds it paused.
		process := m.processor(toGear, inPort, portID, isPorted, portAttrs, wireAttrs, wireLabel)
		slot := m.slots[toGear]
		slot.addInput(inPort)
		deliver := func(ctx context.Context, msg *fluxmsg.FluxMsg) error {
			return slot.run(ctx, func(g sdk.NativeGear) error { return process(ctx, msg, g) })
		}

		// hot is fired by the first delivery on a bus wire: the path is
		// hot. Any message proves it, not only the probe: a consumer that
		// resumes with a backlog delivers that first, and the probe behind
		// it may not come while the gate holds the backlog unacknowledged.
		lane := registry.LaneGuaranteed
		onLane := wireOnLane(wire, sourceRack, m.rackName)
		consumer := ""
		var hot *hotSignal
		if !onLane {
			consumer = bus.WireConsumerName(m.rackName, subject, wire.To)
			hot = newHotSignal(subject)
			m.hotWires[consumer] = hot
		}

		var retryWait time.Duration // zero retries at once
		if wire.RetryWait != "" {
			if retryWait, err = time.ParseDuration(wire.RetryWait); err != nil {
				return fmt.Errorf("wire %s->%s: retry_wait: %w", wire.From, wire.To, err)
			}
		}

		handler := func(ctx context.Context, msg *fluxmsg.FluxMsg) error {
			bus.SetRetryWait(ctx, retryWait)
			if msg == nil {
				m.logger().Error("Subscribe Handler Triggered with nil msg", "subject", subject)
				return nil
			}
			if hot != nil {
				hot.fire()
			}
			if msg.Flags&fluxmsg.FlagSyncProbe != 0 {
				return nil
			}
			// Before the gears start, a message waits at the gate and does
			// not hold up the probe behind it.
			if gate.hold(ctx, msg, deliver) {
				return nil
			}
			return deliver(ctx, msg)
		}

		// A wire inside this Rack goes through memory; one that comes from another
		// Rack, or asked for the guaranteed lane, goes over the bus and has to be
		// confirmed hot before gears start.
		var sub bus.Subscription
		if onLane {
			lane = registry.LaneHot
			sub = m.lane.subscribe(subject, handler)
		} else {
			var busSub bus.Subscription
			busSub, err = bus.SubscribeWire(m.bus, subject, consumer, activatedAt, handler)
			if err != nil {
				return fmt.Errorf("subscribe wire %s->%s error: %w", wire.From, wire.To, err)
			}
			// A pause of the gear lets go of the wire and a resume binds it
			// again, under the same durable consumer.
			ws := &wireSub{subject: subject, consumer: consumer, since: activatedAt, handler: handler, sub: busSub}
			slot.wires = append(slot.wires, ws)
			sub = ws
		}
		m.activeSubs = append(m.activeSubs, sub)
		m.logger().Info("wired", "wire", wireLabel, "subject", subject, "lane", lane, "consumer", consumer)
	}

	// 4. Wait for connectivity convergence
	// Release lock while waiting for convergence to allow handlers to update state
	m.mu.Unlock()
	locked = false
	if errConv := m.waitForConvergence(ctx); errConv != nil {
		return errConv
	}
	m.mu.Lock()
	locked = true

	// 5. Open the taps, before the gears: one that produces messages does so
	// from its start. An open tap follows its gear into the new scenario, or
	// closes with it, and the scenario's own taps open.
	m.taps.Load().Rebind(m.tappableLocked)
	m.applyScenarioTapsLocked(sc)

	// 6. Start Gears
	// A gear an operator resumes or restarts later starts with the same context.
	m.runCtx = ctx
	for name, g := range m.activeGears {
		if err = g.Start(ctx, m.sourceEmit(name)); err != nil {
			return fmt.Errorf("start gear %s error: %w", name, err)
		}
		m.logger().Info("gear started", "name", name)
	}

	// What the wires received before the gears ran goes to them now.
	gate.release()
	return nil
}

// processor returns what hands one message to a gear at one input port, with
// the hop, the tap, the trace and the metrics of a delivery. wireAttrs is nil
// for a message that came by no wire, as an injected one.
func (m *Manager) processor(toGear, inPort string, portID uuid.UUID, isPorted bool, portAttrs, wireAttrs metric.MeasurementOption, wireLabel string) func(ctx context.Context, msg *fluxmsg.FluxMsg, targetGear sdk.NativeGear) error {
	return func(ctx context.Context, msg *fluxmsg.FluxMsg, targetGear sdk.NativeGear) error {
		// Append Hop (Arrival at Target Port)
		msg.Path = append(msg.Path, &fluxmsg.Hop{
			GearID: m.gearID(toGear),
			PortID: portID,
			TSNano: time.Now().UnixNano(),
		})
		m.observeTap(toGear, inPort, tap.In, msg)

		// TRACE Logging: Bus Receive (Port In)
		if m.logger().Enabled(ctx, logger.LevelTrace) || m.trace {
			m.logger().Log(ctx, logger.LevelTrace, "Bus Receive",
				"flux_id", msg.FluxID.String(),
				"wire", wireLabel,
				"gear", toGear,
				"port_id", portID.String(),
				"payload_hex", fmt.Sprintf("0x%x", logger.MaskPAN(msg.RawPayload)),
				"meta", fmt.Sprintf("%v", msg.Metadata),
				"path", formatHops(msg.Path),
			)
		} else if m.debug {
			m.logger().Debug("FluxMsg received",
				"flux_id", msg.FluxID.String(),
				"wire", wireLabel,
			)
		}

		// Delivery to Target Gear
		// Pass the INCOMING CONTEXT (carrying traces) to Process.
		timeoutCtx, cancel := context.WithTimeout(ctx, m.timeout)
		defer cancel()

		// 1. INSTRUMENTATION: Gear Process Span
		tracer := otel.GetTracerProvider().Tracer("fluxrig/runtime")
		spanName := fmt.Sprintf("gear_process %s", toGear)
		processCtx, span := tracer.Start(timeoutCtx, spanName,
			trace.WithAttributes(
				attribute.String("gear", toGear),
				attribute.String("flux_id", msg.FluxID.String()),
			),
		)
		defer span.End()

		start := time.Now()
		// Panic Recovery Middleware (Technical Audit May 2026).
		// A PortedGear is driven via ProcessPort with the arrival
		// port and emits through its PortEmitter, so it produces no return
		// value here (resp stays nil). A plain gear uses Process.
		var resp *fluxmsg.FluxMsg
		var pErr error
		func() {
			defer func() {
				if r := recover(); r != nil {
					m.logger().Error("gear process panic recovered",
						"gear", toGear,
						"panic", r,
						"flux_id", msg.FluxID.String(),
					)
					pErr = fmt.Errorf("gear panic: %v", r)
				}
			}()
			if isPorted {
				pErr = targetGear.(sdk.PortedGear).ProcessPort(processCtx, inPort, msg)
			} else {
				resp, pErr = targetGear.Process(processCtx, msg)
			}
		}()
		duration := float64(time.Since(start).Microseconds()) / 1000.0 // Record in ms for consistency with metric name

		// INSTRUMENTATION: Gear Input
		if tm := telemetry.GetMetrics(); tm != nil {
			metricCtx := ctx
			attrs := metric.WithAttributes(
				attribute.String("gear", toGear),
				attribute.String("flux.id", m.gearID(toGear).String()),
				attribute.String("flux.name", toGear),
			)

			tm.GearMessagesIn.Add(metricCtx, 1, attrs)
			tm.GearProcessingTime.Record(metricCtx, duration, attrs)
			tm.PortMessagesIn.Add(metricCtx, 1, portAttrs)
			if wireAttrs != nil {
				tm.WireMessagesReceived.Add(metricCtx, 1, wireAttrs)
			}

			if pErr != nil {
				tm.GearErrors.Add(metricCtx, 1, attrs)
				if wireAttrs != nil {
					tm.WireErrors.Add(metricCtx, 1, wireAttrs)
				}
			}
		}

		if pErr != nil {
			m.logger().Error("processing failed", "gear", toGear, "flux_id", msg.FluxID.String(), "error", pErr)
			// The status alone: the text of the error is in the log line,
			// and flux_id is on both.
			span.SetStatus(codes.Error, "")
			return pErr
		}

		// A plain gear's Process return goes out the default "out" port.
		// PortedGears emit their own results via the PortEmitter, so resp
		// is nil for them.
		if resp != nil {
			if m.debug {
				m.logger().Debug("FluxMsg processed", "flux_id", resp.FluxID.String())
			}
			_ = m.publishPort(processCtx, toGear, "out", resp)
		}
		return nil
	}
}

// Shutdown stops all active gears and subscriptions.
func (m *Manager) Shutdown() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closeOnce.Do(func() { close(m.closing) })
	m.unbindTaps()
	m.unbindGearCtl()
	// The taps copy what the gears still finish, so they close after them.
	m.stopAll()
	m.taps.Load().CloseAll()
	m.closeKeeper()
	// A shutdown with a live bus and a non-empty outbox gets one bounded
	// drain attempt; with no bus there is nowhere to send, so the count of
	// what is dropped is logged and the process exits with it on record.
	if n := m.outbox.len(); n > 0 {
		m.logger().Info("shutting down with parked emissions", "parked", n)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		m.outbox.drain(ctx, m.bus.Publish, m.logger, false)
		if left := m.outbox.len(); left > 0 {
			m.logger().Warn("shutdown dropped parked emissions", "dropped", left)
		}
	}
}

// Drain signals all active gears to stop accepting new work and complete pending work.
func (m *Manager) Drain(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.logger().Info("Draining Runtime Manager (Graceful Shutdown)")

	// What is queued between the gears on the hot lane is delivered before they are
	// drained: it is held nowhere else, so a stop that dropped it would lose it.
	if err := m.lane.quiesce(ctx); err != nil {
		m.logger().Warn("Runtime Manager Drain: hot lane not empty", "error", err)
	}

	var wg sync.WaitGroup
	var errs []error
	var errMu sync.Mutex

	for name, g := range m.activeGears {
		name := name
		g := g
		wg.Add(1)
		go func() {
			defer wg.Done()
			// m.logger() is safe to call
			if err := g.Drain(ctx); err != nil {
				m.logger().Error("Drain Gear Failed", "name", name, "error", err)
				errMu.Lock()
				errs = append(errs, fmt.Errorf("%s: %w", name, err))
				errMu.Unlock()
			} else {
				m.logger().Info("Gear Drained", "name", name)
			}
		}()
	}

	// Wait for all gears or context timeout
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		// Gears that were draining may have emitted a last message.
		if err := m.lane.quiesce(ctx); err != nil {
			m.logger().Warn("Runtime Manager Drain: hot lane not empty after the gears drained", "error", err)
			return err
		}
		m.logger().Info("Runtime Manager Drained Successfully")
	case <-ctx.Done():
		m.logger().Warn("Runtime Manager Drain Timeout/Context Canceled", "error", ctx.Err())
		return ctx.Err()
	}

	if len(errs) > 0 {
		return fmt.Errorf("drain errors: %v", errs)
	}
	return nil
}

func (m *Manager) stopAll() {
	// What the lane holds for a paused gear is not delivered: its gear does not
	// run, and the quiesce below would wait for it in vain.
	for _, slot := range m.slots {
		slot.closeIfPaused()
	}
	// What is still queued between gears on the hot lane is otherwise silently
	// dropped by Unsubscribe below (laneSub.Unsubscribe: "Whatever was queued
	// and never handled is no longer pending") — the same loss Drain's own
	// quiesce step exists to avoid. stopAll is Drain's sibling teardown path,
	// used by ApplyScenario (between scenarios) and Shutdown, neither of which
	// goes through Drain, so neither got this protection until now.
	quiesce := m.stopQuiesce
	if quiesce <= 0 {
		quiesce = defaultStopQuiesce
	}
	quiesceCtx, cancel := context.WithTimeout(context.Background(), quiesce)
	defer cancel()
	if err := m.lane.quiesce(quiesceCtx); err != nil {
		m.logger().Warn("stopAll: hot lane not empty", "error", err)
	}

	for _, sub := range m.activeSubs {
		_ = sub.Unsubscribe()
	}
	m.activeSubs = nil
	// What the gate still holds is never acknowledged: the wire's durable
	// consumer delivers it again when the next scenario binds it.
	if m.gate != nil {
		m.gate.close()
		m.gate = nil
	}

	for name, g := range m.activeGears {
		_ = g.Stop()
		// A gear that is gone must not keep listening for its commands.
		m.control.Release(name)
		m.logger().Debug("gear stopped", "name", name)
	}
	m.activeGears = make(map[string]sdk.NativeGear)
	for _, slot := range m.slots {
		slot.close()
	}
	m.slots = make(map[string]*gearSlot)
	// gearPorts/gearIDs are read without m.mu on the emit path; reset under
	// portsMu (their sole guard) so a concurrent emit cannot race the reload.
	m.portsMu.Lock()
	m.gearPorts = make(map[string]map[string]uuid.UUID)
	m.gearIDs = make(map[string]uuid.UUID)
	m.busSubjects = make(map[string]bool)
	m.portsMu.Unlock()
	m.hotWires = make(map[string]*hotSignal)
}

// hotSignal is closed by the first delivery on one bus wire.
type hotSignal struct {
	subject string
	ch      chan struct{}
	once    sync.Once
}

func newHotSignal(subject string) *hotSignal {
	return &hotSignal{subject: subject, ch: make(chan struct{})}
}

func (h *hotSignal) fire() { h.once.Do(func() { close(h.ch) }) }

// parsePortRef splits a wire endpoint into (rack, gear, port). Every segment is
// dot-free (port names may not contain dots), so the level is unambiguous by
// segment count:
//
//	"gear.port"       -> ("",   gear, port)  rack implied by the gear's deploy
//	"rack.gear.port"  -> (rack, gear, port)  explicit rack / replica instance
//
// A bare "gear" yields empty rack and port.
func parsePortRef(ref string) (rack, gear, port string) {
	parts := strings.Split(ref, ".")
	switch len(parts) {
	case 2:
		return "", parts[0], parts[1]
	case 3:
		return parts[0], parts[1], parts[2]
	default:
		// Malformed (1 or >3 segments); validation rejects these upstream.
		return "", parts[0], strings.Join(parts[1:], ".")
	}
}

func (m *Manager) waitForConvergence(ctx context.Context) error {
	// ApplyScenario calls this with m.mu released, and a reload can replace
	// m.hotWires meanwhile. Snapshotting it into pending here, under the lock,
	// is the only read of the field itself; everything after this reads
	// pending, a local copy nothing else touches. A wire's handler closes its
	// signal without the lock.
	m.mu.Lock()
	pending := make(map[string]*hotSignal, len(m.hotWires))
	for name, sig := range m.hotWires {
		pending[name] = sig
	}
	m.mu.Unlock()

	if len(pending) == 0 {
		return nil
	}

	m.logger().Info("waiting for data-plane convergence", "wires", len(pending))

	// 2. Relentless Probe Loop
	// Probes are sent again every rack.handshake_interval, to cover the
	// propagation lag of JetStream.
	ticker := time.NewTicker(m.probeInterval())
	defer ticker.Stop()

	timeout := time.NewTimer(m.convergenceTimeout)
	defer timeout.Stop()

	emitProbes := func() {
		subjects := make(map[string]bool, len(pending))
		for _, sig := range pending {
			subjects[sig.subject] = true
		}
		for subject := range subjects {
			probe := fluxmsg.New()
			probe.Flags |= fluxmsg.FlagSyncProbe
			id, _ := m.idGen.NextFluxID()
			probe.FluxID = id

			m.logger().Debug("emitting sync probe", "subject", subject)
			if err := m.bus.Publish(ctx, subject, probe); err != nil {
				m.logger().Warn("failed to emit probe", "subject", subject, "error", err)
			}
		}
	}

	// Initial emission
	emitProbes()

	// 3. Parallel Collector
	// Each subject's channel is closed by the probe handler; a forwarder per
	// subject turns that into a case of the select below. Checking them only
	// when no other case was ready never saw them when a probe publish took
	// longer than a tick, as across a slow link: a tick was then always due.
	converged := make(chan string, len(pending))
	stop := make(chan struct{})
	defer close(stop)
	for name, sig := range pending {
		go func(name string, ch chan struct{}) {
			select {
			case <-ch:
				converged <- name
			case <-stop:
			}
		}(name, sig.ch)
	}

	for len(pending) > 0 {
		select {
		case name := <-converged:
			m.logger().Debug("wire converged (path is hot)", "consumer", name, "subject", pending[name].subject)
			delete(pending, name)
		case <-ticker.C:
			// Re-emit for all still pending
			emitProbes()
		case <-timeout.C:
			var remaining []string
			for _, sig := range pending {
				remaining = append(remaining, sig.subject)
			}
			sort.Strings(remaining)
			return fmt.Errorf("timeout waiting for subject convergence: %v", remaining)
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	m.logger().Info("all data-plane subjects hot. starting gears")
	return nil
}

// defaultProbeInterval is the default of rack.handshake_interval, for a
// Manager built without one.
const defaultProbeInterval = 500 * time.Millisecond

// probeInterval is how often waitForConvergence sends its probes again.
func (m *Manager) probeInterval() time.Duration {
	if m.handshakeInterval > 0 {
		return m.handshakeInterval
	}
	return defaultProbeInterval
}

func formatHops(path []*fluxmsg.Hop) string {
	if len(path) == 0 {
		return "[]"
	}
	res := "["
	for i, h := range path {
		if i > 0 {
			res += ", "
		}
		res += fmt.Sprintf("{g:%s, p:%s}", h.GearID, h.PortID)
	}
	res += "]"
	return res
}
