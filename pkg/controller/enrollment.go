// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/fxamacker/cbor/v2"
	"github.com/google/uuid"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/idgen"
	"github.com/jaab-tech/fluxrig/pkg/pki"
	"github.com/jaab-tech/fluxrig/pkg/record"
	"github.com/jaab-tech/fluxrig/pkg/registry"
	"github.com/jaab-tech/fluxrig/pkg/router"
	"github.com/jaab-tech/fluxrig/pkg/version"
)

// ScenarioProvider defines the subset of ScenarioController used by Enrollment.
type ScenarioProvider interface {
	PushActiveToRackSince(ctx context.Context, rackName string, since time.Time) error
}

// EnrollmentController handles Rack registration and heartbeats.
type EnrollmentController struct {
	reg       registry.Registry
	publisher message.Publisher
	signer    *pki.ClusterKey
	scenario  ScenarioProvider
	mixerID   uuid.UUID // Mixer's fluxEntityID
	pushDelay time.Duration
	// registerTimeout bounds one registry call (register, get, heartbeat).
	registerTimeout time.Duration
	// pushCtx is the lifetime of the pushes that follow an enrollment. It
	// ends when the Mixer stops. pushTimeout bounds one push.
	pushCtx         context.Context
	pushTimeout     time.Duration
	processedHellos sync.Map // Deduplication cache: name|MachineID -> time.Time
	// lastSweep is the unix-nano time of the last pass that removed expired
	// dedup entries. The keys come from the Hello, so without the sweep a
	// stream of distinct names grows the map for as long as the Mixer runs.
	lastSweep atomic.Int64
	started   time.Time // when this Mixer started: an older Hello is a replay
	now       func() time.Time
	logger    *slog.Logger
	audit     func(context.Context, record.Event) error
}

// helloThrottle is how long a Hello from the same name and MachineID is
// ignored after one is processed.
const helloThrottle = 1 * time.Second

// defaultRegisterTimeout bounds one registry call of the enrollment
// controller (register, get, heartbeat) when the controller was built
// without one. The registry is a network wait and must not hang a handler
// forever.
const defaultRegisterTimeout = 10 * time.Second

// defaultPushTimeout bounds the push of the active scenario that follows an
// enrollment when the controller was built without one.
const defaultPushTimeout = 10 * time.Second

func NewEnrollmentController(log *slog.Logger, reg registry.Registry, pub message.Publisher, signer *pki.ClusterKey, mixerID uuid.UUID, pushDelay time.Duration) *EnrollmentController {
	return &EnrollmentController{
		reg:             reg,
		publisher:       pub,
		signer:          signer,
		mixerID:         mixerID,
		pushDelay:       pushDelay,
		registerTimeout: defaultRegisterTimeout,
		pushCtx:         context.Background(),
		pushTimeout:     defaultPushTimeout,
		now:             time.Now,
		started:         time.Now(),
		logger:          log,
	}
}

// SetRegisterTimeout bounds one registry call (register, get, heartbeat).
// Zero or less restores the default.
func (c *EnrollmentController) SetRegisterTimeout(d time.Duration) {
	if d <= 0 {
		d = defaultRegisterTimeout
	}
	c.registerTimeout = d
}

// SetPushContext sets the lifetime of the pushes that follow an enrollment.
// When ctx ends, a push that still waits for its delay is dropped and a push
// in flight is cancelled. Pass the context that ends when the Mixer stops.
func (c *EnrollmentController) SetPushContext(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	c.pushCtx = ctx
}

// SetAuditRecorder records successful enrollment changes in the Mixer's audit
// trail. It is nil when [record] is off. A failed publish is reported by the
// audit emitter and does not reject a Rack that has already registered.
func (c *EnrollmentController) SetAuditRecorder(emit func(context.Context, record.Event) error) {
	c.audit = emit
}

// SetPushTimeout bounds one push of the active scenario after an enrollment.
// Zero or less restores the default.
func (c *EnrollmentController) SetPushTimeout(d time.Duration) {
	if d <= 0 {
		d = defaultPushTimeout
	}
	c.pushTimeout = d
}

// throttled reports whether a Hello with this key arrived within
// helloThrottle of the last one processed, and records it when it did not.
// At most once per helloThrottle it also removes the entries that have
// expired, so the map holds only the keys seen in the last two windows.
func (c *EnrollmentController) throttled(key string) bool {
	now := c.now()
	if val, loaded := c.processedHellos.Load(key); loaded {
		if now.Sub(val.(time.Time)) < helloThrottle {
			return true
		}
	}
	c.processedHellos.Store(key, now)

	last := c.lastSweep.Load()
	if now.UnixNano()-last >= int64(helloThrottle) && c.lastSweep.CompareAndSwap(last, now.UnixNano()) {
		c.processedHellos.Range(func(k, v any) bool {
			if now.Sub(v.(time.Time)) >= helloThrottle {
				c.processedHellos.Delete(k)
			}
			return true
		})
	}
	return false
}

// SetScenario sets the scenario provider for pushing active scenarios on registration.
func (c *EnrollmentController) SetScenario(sc ScenarioProvider) {
	c.scenario = sc
}

func (c *EnrollmentController) RegisterRoutes(r *router.RouterWrapper) {
	// Hello Handler
	r.Router.AddHandler(
		"enrollment_hello",
		fluxmsg.SubjectAgentHello,
		r.Sub,
		"no_publish",
		nil,
		c.HandleHello,
	)

	// Heartbeat Handler
	r.Router.AddHandler(
		"enrollment_heartbeat",
		fluxmsg.SubjectAgentHeartbeat,
		r.Sub,
		"no_publish",
		nil,
		c.HandleHeartbeat,
	)
}

// sentBefore reports whether the message with this ID, a UUID v7, was made
// before t.
func sentBefore(id uuid.UUID, t time.Time) bool {
	if id.Version() != 7 {
		return false
	}
	sec, nsec := id.Time().UnixTime()
	return time.Unix(sec, nsec).Before(t)
}

func (c *EnrollmentController) HandleHello(msg *message.Message) ([]*message.Message, error) {
	c.logger.Debug("MIXER HandleHello Triggered", "len", len(msg.Payload))
	// 1. Unmarshal FluxMsg
	var fm fluxmsg.FluxMsg
	if err := cbor.Unmarshal(msg.Payload, &fm); err != nil {
		c.logger.Error("failed to unmarshal hello", "error", err)
		return nil, nil // Don't retry malformed
	}

	// 2. Parse Hello Payload
	hello, err := fluxmsg.ParseHello(fm.Data)
	if err != nil {
		c.logger.Error("invalid hello payload", "error", err)
		return nil, nil
	}

	c.logger.Info("Received Hello", "name", hello.Name, "id", hello.MachineID, "ip", hello.IP, "port", hello.Port, "kind", hello.Kind)

	// A kind the Mixer does not know is refused before anything is written.
	// It is not a denial of the identity, so the node is not told to drop it.
	if !registry.ValidKind(hello.Kind) {
		c.logger.Warn("Hello refused: unknown node kind", "name", hello.Name, "kind", hello.Kind)
		return nil, nil
	}

	// Deduplication Check with TTL. This used to skip entirely whenever a
	// secret was present ("bypassed for recovery"), but hello.Secret is
	// caller-supplied and unverified at this point: any Hello carrying any
	// non-empty string, valid or not, skipped the throttle, which is a flood
	// vector, not a recovery path. The throttle applies to every Hello now.
	//
	// Keyed by name AND MachineID, not name alone: a Rack whose Hello was
	// just denied drops its cached MachineID and immediately retries as a
	// fresh identity (MachineID uuid.Nil) to re-provision. That retry must
	// not be silently swallowed as a "duplicate" of the denied one just
	// because it shares a name; it is a different identity attempting a
	// different (fresh-registration) code path.
	dedupKey := hello.Name + "|" + hello.MachineID.String()
	if c.throttled(dedupKey) {
		c.logger.Warn("Duplicate Hello ignored (throttled)", "name", hello.Name, "id", hello.MachineID)
		return nil, nil
	}

	// 3. Register
	ctx, cancel := context.WithTimeout(context.Background(), c.registerTimeout)
	defer cancel()

	var attrs map[string]any
	if hello.Kind != "" {
		attrs = map[string]any{registry.AttrKind: hello.Kind}
	}
	rack, err := c.reg.RegisterEntity(ctx, uint8(idgen.EntityRack), hello.MachineID, hello.Name, hello.Secret, hello.IP, hello.Port, hello.Version, hello.Config, attrs, c.mixerID)
	if err != nil {
		if err == registry.ErrNameConflict && sentBefore(fm.FluxID, c.started) {
			// The bus gives a Mixer that starts the last Hello it holds. A
			// Rack that has enrolled since is registered under that name.
			c.logger.Info("Ignoring a Hello from before this Mixer started: the name is registered already", "name", hello.Name)
			return nil, nil
		}
		c.logger.Error("failed to register rack", "error", err)
		if err == registry.ErrNameConflict {
			// Do not retry on name conflict, it requires manual intervention
			return nil, nil
		}
		if err == registry.ErrBootstrapSecretMismatch {
			// The caller's MachineID is unknown to us (fresh, or its prior
			// registration was removed by an admin) and it did not present
			// the current bootstrap secret: most often this is a Rack that
			// still holds a passport for an identity we no longer recognize.
			// Tell it explicitly, rather than staying silent, so it drops
			// that stale identity and re-provisions instead of concluding
			// the Mixer is merely unreachable and resuming offline forever.
			c.publishDenied(hello.Name, hello.Nonce)
			return nil, nil
		}
		// For other errors (DB down), we might want Watermill to retry
		return nil, err
	}

	c.logger.Info("Rack Registered", "id", rack.MachineID, "name", rack.Name, "status", rack.Status)
	if c.audit != nil {
		action := "rack.hello"
		if hello.MachineID == uuid.Nil {
			action = "rack.enroll"
		}
		auditAttrs := map[string]string{"rack_id": rack.MachineID.String(), "status": rack.Status}
		if rack.Kind != "" {
			auditAttrs["kind"] = rack.Kind
		}
		auditErr := c.audit(ctx, record.Event{Action: action, Actor: "rack:" + rack.Name, Object: rack.Name, Attrs: auditAttrs})
		if auditErr != nil {
			c.logger.Warn("audit trail did not take the enrollment record", "rack", rack.Name, "error", auditErr)
		}
	}

	// 4. Issue Passport (StateEnvelope)
	// Construct Rack State with lifecycle metadata. rack.Secret is set only
	// on a fresh registration, the one time the registry holds the
	// plaintext; every other passport carries no secret, and the Rack keeps
	// the one it received first.
	rackState := pki.RackState{
		MixerID:     c.mixerID,
		MachineID:   rack.MachineID,
		Name:        rack.Name,
		Status:      rack.Status,
		Secret:      rack.Secret,
		MixerPublic: c.signer.Public,
		Version:     version.Version,
		CreatedAt:   rack.FirstSeen.Unix(),
		UpdatedAt:   rack.LastSeen.Unix(),
		UpdateCount: rack.UpdateCount,
	}

	// Create Envelope and Sign
	envelope, err := c.signer.Sign(&rackState)
	if err != nil {
		c.logger.Error("failed to sign state", "error", err)
		return nil, err
	}

	// Serialize Envelope
	envBytes, err := cbor.Marshal(envelope)
	if err != nil {
		c.logger.Error("failed to marshal envelope", "error", err)
		return nil, err
	}

	// Publish Response
	// Topic: fluxrig.agent.enrollment.<Name>.<Nonce>. Both are caller-supplied;
	// sanitized so a name or nonce containing "." (a subject separator) or a
	// wildcard cannot reroute this reply onto, or across, another subject.
	topic := fmt.Sprintf("flux.agent.enrollment.%s.%s", sanitizeName(hello.Name), sanitizeName(hello.Nonce))

	// Prepare HelloResponse
	resp := fluxmsg.HelloResponse{
		Status:   rack.Status,
		Passport: envBytes,
		Message:  fmt.Sprintf("Welcome to fluxrig. Status: %s", rack.Status),
	}
	respData, _ := resp.ToData() // Convert to map[string]any

	respMsg := fluxmsg.New()
	respMsg.Data = respData // Send as Data payload

	respBytes, err := cbor.Marshal(respMsg)
	if err != nil {
		return nil, err
	}

	pubMsg := message.NewMessage(watermill.NewUUID(), respBytes)

	if err := c.publisher.Publish(topic, pubMsg); err != nil {
		c.logger.Error("failed to publish enrollment response", "topic", topic, "error", err)
		return nil, err
	}

	c.logger.Info("Issued Passport", "name", rack.Name, "topic", topic)

	// 5. If there is an active scenario, push it to the rack immediately. A
	// node of another kind runs no scenario.
	if c.scenario != nil && rack.Kind == "" {
		// The Rack subscribes to its scenario topic only after it receives
		// its Passport, and pushDelay is the time this push gives it for
		// that. An activation delivered before then can be lost, so only a
		// delivery after the Rack listens lets the push skip.
		listening := time.Now().Add(c.pushDelay)
		// The push outlives the Hello. The subscriber cancels the message
		// context as soon as this handler returns, so the push waits on
		// the lifetime of the Mixer instead, and pushTimeout bounds it.
		lifetime := c.pushCtx
		go func() {
			// Delay to ensure Rack has subscribed to its scenario topic.
			if c.pushDelay > 0 {
				timer := time.NewTimer(c.pushDelay)
				defer timer.Stop()
				select {
				case <-lifetime.Done():
					return
				case <-timer.C:
				}
			} else if lifetime.Err() != nil {
				return
			}
			pushCtx, cancel := context.WithTimeout(lifetime, c.pushTimeout)
			defer cancel()
			if err := c.scenario.PushActiveToRackSince(pushCtx, rack.Name, listening); err != nil {
				c.logger.Warn("Failed to push active scenario to new rack", "rack", rack.Name, "error", err)
			}
		}()
	}

	return nil, nil
}

// publishDenied tells a Rack its Hello was rejected, on the same reply topic
// a successful Hello would have used, with an empty Passport and a "denied"
// status. Without this, a Rack whose MachineID we don't recognize (a fresh
// one with the wrong secret, or one whose registration was removed) gets no
// reply at all, which is indistinguishable on its side from the Mixer being
// unreachable, so it eventually resumes offline with its stale identity
// forever, instead of dropping it and re-provisioning as a new Zero-Config
// identity. A publish failure here is logged, not returned: the caller
// already decided not to have Watermill retry this Hello.
func (c *EnrollmentController) publishDenied(name, nonce string) {
	topic := fmt.Sprintf("flux.agent.enrollment.%s.%s", sanitizeName(name), sanitizeName(nonce))

	resp := fluxmsg.HelloResponse{
		Status:  "denied",
		Message: "registration denied: unrecognized identity or invalid bootstrap secret",
	}
	respData, err := resp.ToData()
	if err != nil {
		c.logger.Error("failed to build denial response", "error", err)
		return
	}

	respMsg := fluxmsg.New()
	respMsg.Data = respData

	respBytes, err := cbor.Marshal(respMsg)
	if err != nil {
		c.logger.Error("failed to marshal denial response", "error", err)
		return
	}

	if err := c.publisher.Publish(topic, message.NewMessage(watermill.NewUUID(), respBytes)); err != nil {
		c.logger.Error("failed to publish denial response", "topic", topic, "error", err)
	}
}

func (c *EnrollmentController) HandleHeartbeat(msg *message.Message) ([]*message.Message, error) {
	var fm fluxmsg.FluxMsg
	if err := cbor.Unmarshal(msg.Payload, &fm); err != nil {
		return nil, nil
	}

	hb, err := fluxmsg.ParseHeartbeat(fm.Data)
	if err != nil {
		c.logger.Warn("invalid heartbeat payload", "error", err)
		return nil, nil
	}

	// Authenticate before touching any state: without this, any caller who
	// learned a MachineID (formerly disclosed by the unauthenticated /racks
	// endpoint) could forge liveness and overwrite that Rack's stats and
	// config with none of its own.
	ctx, cancel := context.WithTimeout(context.Background(), c.registerTimeout)
	defer cancel()
	rack, err := c.reg.Get(ctx, hb.MachineID)
	if err != nil {
		c.logger.Warn("Heartbeat dropped: the Rack is not readable in the registry", "id", hb.MachineID, "error", err)
		return nil, nil
	}
	if !registry.SecretMatches(rack.SecretHash, hb.Secret) {
		c.logger.Warn("Heartbeat rejected: secret mismatch", "id", hb.MachineID)
		return nil, nil
	}

	// Update LastSeen
	c.logger.Debug("Heartbeat", "id", hb.MachineID)
	if errHB := c.reg.Heartbeat(ctx, hb.MachineID, hb.Stats, hb.Config); errHB != nil {
		c.logger.Warn("Heartbeat dropped: presence was not recorded", "id", hb.MachineID, "error", errHB)
		return nil, nil
	}

	// Prepare Response
	resp := fluxmsg.HeartbeatResponse{
		Status:  rack.Status,
		Command: "",
	}
	if rack.Status == "inactive" {
		resp.Command = "sleep"
	}

	respData, _ := resp.ToData()

	respMsg := fluxmsg.New()
	respMsg.Data = respData
	respMsg.SrcGearID = uuid.Nil

	respBytes, err := cbor.Marshal(respMsg)
	if err != nil {
		return nil, err
	}

	// Reply with Status Update via Notification Topic
	// Racks listen to their notify subject for status changes.
	topic := fluxmsg.NotifySubject(rack.Name, hb.MachineID)

	pubMsg := message.NewMessage(watermill.NewUUID(), respBytes)
	if err := c.publisher.Publish(topic, pubMsg); err != nil {
		c.logger.Error("failed to publish heartbeat response", "topic", topic, "error", err)
	}

	return nil, nil
}
