// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package commands

import (
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/fxamacker/cbor/v2"
	"github.com/spf13/cobra"
	"gopkg.in/yaml.v3"

	"github.com/google/uuid"

	"github.com/jaab-tech/fluxrig/pkg/bus"
	"github.com/jaab-tech/fluxrig/pkg/config"
	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/idgen"
	"github.com/jaab-tech/fluxrig/pkg/lockfile"
	loggerPkg "github.com/jaab-tech/fluxrig/pkg/logger"
	"github.com/jaab-tech/fluxrig/pkg/manager"
	"github.com/jaab-tech/fluxrig/pkg/netutil"
	"github.com/jaab-tech/fluxrig/pkg/pki"
	"github.com/jaab-tech/fluxrig/pkg/registry"
	rt "github.com/jaab-tech/fluxrig/pkg/runtime"
	"github.com/jaab-tech/fluxrig/pkg/telemetry"
	"github.com/jaab-tech/fluxrig/pkg/version"
)

// transientBusError reports a failure that passes once the cluster settles:
// it is electing a leader or still forming, no Mixer has provisioned the
// streams yet, or the connection moved to another server under the request.
// A session that meets one starts again rather than going on without what it
// failed to set up.
func transientBusError(err error) bool {
	return bus.Unavailable(err) || bus.NotProvisioned(err) || bus.Disconnected(err)
}

// ErrReconnect indicates the agent needs to restart its session (e.g. identity change)
var ErrReconnect = fmt.Errorf("reconnect needed")

// pingInterval is snake.ping_interval, validated at load; zero keeps the
// client default.
func pingInterval(cfg config.SnakeConfig) time.Duration {
	d, _ := time.ParseDuration(cfg.PingInterval)
	return d
}

// sanitizeSubjectToken restricts a token used to build a NATS subject to
// alphanumeric, hyphen and underscore, matching pkg/controller's own
// sanitizeName exactly (character-for-character, including the empty-name
// fallback). The Mixer applies that same function to the name and nonce it
// echoes back in the enrollment reply topic; this Rack must compute the
// identical string to ever subscribe to the right one.
func sanitizeSubjectToken(s string) string {
	return fluxmsg.SubjectToken(s)
}

// gracefulDrain drains all gears within a bounded deadline before the deferred
// Shutdown() closes them. Both the shutdown-command path and the SIGTERM/SIGINT
// path use it, so an ordinary stop never drops in-flight work silently. The
// deadline is config-driven (rack.drain_timeout) and must exceed the largest
// gear ticket TTL; when drain is abandoned the still-open work is surfaced in
// the error, not dropped quietly.
func gracefulDrain(rtManager *rt.Manager, timeout time.Duration, logger *slog.Logger) {
	if rtManager == nil {
		return
	}
	drainCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := rtManager.Drain(drainCtx); err != nil {
		logger.Error("Graceful drain incomplete; in-flight work may be interrupted",
			"timeout", timeout, "error", err)
	} else {
		logger.Info("All Gears Drained Successfully")
	}
}

// RunAgent implements the main loop of the fluxrig Rack Agent.
func RunAgent(cfg *config.RackConfig, logger *slog.Logger, logBuffer *telemetry.BufferHandler) error {
	logger.Debug("Starting Rack Agent", "config", cfg)
	if err := checkKind(cfg.Rack.Kind); err != nil {
		return err
	}

	// 0. Ensure DataDir exists and acquire lock
	if err := os.MkdirAll(cfg.Store.Dir, 0750); err != nil {
		return fmt.Errorf("failed to create data directory: %w", err)
	}
	lockPath := filepath.Join(cfg.Store.Dir, ".lock")
	lock, err := lockfile.Acquire(lockPath)
	if err != nil {
		return fmt.Errorf("INSTANCE ERROR: %v (Is another agent running in %s?)", err, cfg.Store.Dir)
	}
	defer func() {
		if err := lock.Release(); err != nil {
			logger.Error("failed to release instance lock", "error", err)
		}
	}()

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	// A stop is expected: what fails while the process stops is a warning.
	loggerPkg.HoldWhenDone(ctx)
	defer cancel()

	// What a session that started without the bus leaves for the next one: the gears
	// it is running. If the Rack stops before another session takes them, they stop.
	var carry sessionCarry
	defer func() {
		if carry.runtime != nil {
			carry.runtime.Shutdown()
		}
	}()

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err := runSession(ctx, cfg, logger, logBuffer, &carry)
		if errors.Is(err, ErrRejoin) {
			logger.Info("The bus is back: starting a session that joins the Mixer and keeps the running gears")
			continue
		}
		if err == ErrReconnect {
			logger.Info("Restarting Session")
			// Brief pause to allow connection cleanup propagation
			time.Sleep(500 * time.Millisecond)
			continue
		}
		return err
	}
}

// telemetryConnectOptions builds the ConnectOptions for a telemetry bus
// dial from the same TLS-relevant config fields as the main bus dial. Both
// telemetry dial sites in runSession call this instead of building their
// own literal, so the two cannot drift from the main dial's TLS posture the
// way they once did: RootCA was threaded through but InsecureSkipVerify was
// not, so an operator relying on insecure_skip_verify (self-signed certs,
// no distributed CA file) got a Rack that connected fine but had telemetry
// silently fail its TLS handshake.
func telemetryConnectOptions(cfg *config.RackConfig, clientName string, connectTimeout, reconnectWait, inactiveThreshold, initialRetryWait time.Duration, initialRetryAttempts int, opTimeout time.Duration) bus.ConnectOptions {
	return bus.ConnectOptions{
		Name:                 clientName + "-telemetry",
		ConnectTimeout:       connectTimeout,
		ReconnectWait:        reconnectWait,
		OperationTimeout:     opTimeout,
		Domain:               cfg.Snake.Domain,
		InactiveThreshold:    inactiveThreshold,
		KeepConsumers:        cfg.Snake.External,
		InitialRetryWait:     initialRetryWait,
		InitialRetryAttempts: initialRetryAttempts,
		RootCA:               cfg.Snake.RootCAFile,
		ClientCert:           cfg.Snake.ClientCertFile,
		ClientKey:            cfg.Snake.ClientKeyFile,
		Credentials:          cfg.Snake.CredentialsFile,
		InboxPrefix:          bus.RackInboxPrefix(clientName),
		PingInterval:         pingInterval(cfg.Snake),
		MaxPingsOut:          cfg.Snake.MaxPingsOut,
		External:             cfg.Snake.External,
		InsecureSkipVerify:   cfg.Snake.InsecureSkipVerify,
		FailoverAfter:        cfg.Snake.FailoverAfter,
	}
}

//nolint:gocyclo // already at the threshold before the enrollment-denial branch; splitting the passport/telemetry init block risks breaking its defer-timed bus cleanup for a 1-point reduction
func runSession(ctx context.Context, cfg *config.RackConfig, logger *slog.Logger, logBuffer *telemetry.BufferHandler, carry *sessionCarry) error {
	// 0. Set Message Limits (Priority 1 Hardening)
	fluxmsg.SetLimits(cfg.Rack.MaxHops, cfg.Rack.MaxPayloadSize)

	// 0. Try Load Passport (Offline Capability)
	statePath := filepath.Join(cfg.Base.StateDir, cfg.Base.StateFile)
	logger.Debug("Attempting to load Passport", "path", statePath)
	// Before any Passport exists, this Rack has no secret of its own to
	// present. rack.bootstrap_secret is what a first-ever Hello sends
	// instead, and it must match the Mixer's enrollment.bootstrap_secret
	// (both default to "fluxrig") for Zero-Config enrollment to work at all:
	// nothing compared this before RegisterEntity started requiring it.
	secret := cfg.Rack.BootstrapSecret
	var currentStatus string
	if env, err := pki.LoadStateEnvelope(statePath); err == nil {
		if s, errVer := verifyPassport(statePath, env); errVer == nil {
			logger.Debug("Loaded Cached Passport", "id", s.MachineID, "name", s.Name)
			cfg.Rack.MachineID = s.MachineID
			cfg.Base.Name = s.Name // Ensure name is loaded for telemetry init
			secret = rackSecret(statePath, s.Secret)
			currentStatus = s.Status
		} else {
			logger.Error("Failed to verify cached passport", "error", errVer)
		}
	} else {
		logger.Debug("No cached passport found or load failed", "error", err)
	}

	// 1. Parse Timeouts
	initialRetryAttempts := cfg.Snake.InitialRetryAttempts

	// Synchronization Contexts
	// These are now strictly configuration-driven with safe defaults in pkg/config
	limits, errLimits := parseRackTimeouts(cfg)
	if errLimits != nil {
		return errLimits
	}
	if errOrder := rt.ValidateOutboxOrder(cfg.Rack.OutboxOrder); errOrder != nil {
		return errOrder
	}
	cleanupTimeout, drainTimeout, convTimeout := limits.cleanup, limits.drain, limits.convergence
	handshakeInterval, subRetryWait, opTimeout := limits.handshake, limits.subscriptionRetry, limits.operation
	initialRetryWait, offlineStartTimeout := limits.initialRetryWait, limits.offlineStart
	offlineRetryInterval := limits.offlineRetry
	connectTimeout, reconnectWait := limits.connect, limits.reconnectWait
	enrollTimeout, enrollInterval := limits.enrollTimeout, limits.enrollInterval
	hbInterval, inactiveThreshold := limits.heartbeat, limits.inactiveThreshold

	// 2. Identify effective name for Enrollment and Bus
	helloName := cfg.Base.Name
	if helloName == "" {
		prefix := cfg.Rack.NamePrefix
		if prefix == "" {
			prefix = "node-"
		}
		helloName = fmt.Sprintf("%spending-%d", prefix, time.Now().UnixNano())
	}
	logger = logger.With("name", helloName)

	// 2b. Connect to Bus
	logger.Debug("Connecting to Snake", "url", cfg.Snake.URL, "name", helloName)
	opts := bus.ConnectOptions{
		Name:                      helloName, // Must match helloName for Mixer topology mapping
		Domain:                    cfg.Snake.Domain,
		ConnectTimeout:            connectTimeout,
		ReconnectWait:             reconnectWait,
		OperationTimeout:          opTimeout,
		SubscriptionRetryWait:     subRetryWait,
		SubscriptionRetryAttempts: cfg.Snake.SubscriptionRetryAttempts,
		InactiveThreshold:         inactiveThreshold,
		KeepConsumers:             cfg.Snake.External,
		InitialRetryWait:          initialRetryWait,
		InitialRetryAttempts:      initialRetryAttempts,
		RootCA:                    cfg.Snake.RootCAFile,
		ClientCert:                cfg.Snake.ClientCertFile,
		ClientKey:                 cfg.Snake.ClientKeyFile,
		Credentials:               cfg.Snake.CredentialsFile,
		InboxPrefix:               bus.RackInboxPrefix(helloName),
		PingInterval:              pingInterval(cfg.Snake),
		MaxPingsOut:               cfg.Snake.MaxPingsOut,
		AckWait:                   limits.ackWait,
		External:                  cfg.Snake.External,
		InsecureSkipVerify:        cfg.Snake.InsecureSkipVerify,
		// A SIGTERM/SIGINT during the initial connect retry is observed
		// between attempts instead of only after the whole retry budget
		// elapses (up to ~37s by default, longer with a configured timeout).
		Ctx: ctx,
	}
	// The consumers of the wires are durable and named for this Rack.
	opts.WireConsumerInactiveThreshold = limits.wireInactive
	opts.DLQEnabled = cfg.Snake.DLQEnabled
	opts.DLQSubject = cfg.Snake.DLQSubject
	opts.DLQPublishTimeout = limits.dlqPublish
	opts.FailoverAfter = cfg.Snake.FailoverAfter
	opts.ConsumerReplicas = cfg.Snake.ConsumerReplicas
	opts.ConsumerMissedHeartbeats = cfg.Snake.ConsumerMissedHeartbeats
	opts.InitialRetryTimeout = offlineStartBound(cfg.Rack.MachineID, offlineStartTimeout)
	natsBus := bus.NewNatsBus(cfg.Snake.StreamName)
	busConnected := false

	clientName := helloName

	// Initialize ID Generator
	mID := cfg.Rack.MachineID
	gen, err := idgen.New(mID)
	if err != nil {
		return err
	}

	// A session that started without the bus may have left gears running. When they
	// are this Rack's, this session takes them over instead of starting its own.
	incoming, adopted := carry.take(mID, helloName, logger)

	isSessionActive := false
	runtimeStarted := false
	var lastScenario *registry.Scenario
	// pendingPayload is the payload behind lastScenario: kept until the Rack is
	// promoted and applies it, and only then saved as its local copy.
	var pendingPayload *fluxmsg.ScenarioPayload

	// The Rack keeps its own copy of the last scenario it applied, so a restart
	// resumes it without waiting for the Mixer to send it again.
	scenarios := incoming.scenarios
	if scenarios == nil {
		scenarios = newScenarioSession(cfg)
	}
	var telBusCleanup *bus.NatsBus
	var telShutdown func(context.Context) error
	var rtManager *rt.Manager

	if currentStatus == "active" {
		isSessionActive = true
		runtimeStarted = true
	}

	if errCon := natsBus.Connect(cfg.Snake.URL, opts); errCon != nil {
		if cfg.Rack.MachineID != uuid.Nil {
			logger.Warn("Snake Unavailable. Starting in OFFLINE Mode", "error", errCon)
		} else {
			return fmt.Errorf("bus unavailable and no passport found: %w", errCon)
		}
	} else {
		busConnected = true
		defer natsBus.Close()
		logger.Info("Bus Connected")

		// NOTE: Telemetry initialization is DEFERRED until after passport verification.
		// This ensures we initialize with the correct identity (Name + ID) from the start,
		// avoiding dual MeterProvider issues with stale "pending" identity.
		// See: initTelemetryDeferred() called after passport verification.
	}

	// 2.5 Initialize Spec Manager & Runtime

	// Spec Manager (Git-backed Registry). Gears that keep running hold the one they
	// started with, so a session that takes them over keeps it too.
	specStorePath := filepath.Join(cfg.Store.Dir, "store")
	specMgr := incoming.specMgr
	if specMgr == nil {
		newSpecMgr, errMgr := manager.NewManager(specStorePath)
		if errMgr != nil {
			return fmt.Errorf("failed to init spec manager: %w", errMgr)
		}
		specMgr = newSpecMgr
	}

	// INSTRUMENTATION: Wrap Bus
	managedBus := telemetry.NewInstrumentedBus(natsBus, nil)

	// A node of another kind runs its code while its enrollment is active, on
	// this session's bus. It stops before the bus closes.
	var kindRun *kindSession
	defer func() { kindRun.stop(cleanupTimeout, logger) }()
	startKindRun := func(name string, id uuid.UUID) {
		if kindRun != nil || cfg.Rack.Kind == "" || !busConnected || id == uuid.Nil {
			return
		}
		kindRun = startKind(ctx, cfg.Rack.Kind, KindSession{Name: name, MachineID: id, Kind: cfg.Rack.Kind, Bus: managedBus, Logger: logger, Config: cfg})
	}

	// Runtime Helper: Re-initializes the routing layer with correct identity
	reinitRuntime := func(nodeID uuid.UUID, nodeName string, nodeGen *idgen.IDGenerator) {
		pubKey := mixerPublicKey(statePath)
		if rtManager != nil && rtManager.SameIdentity(nodeID, nodeName, pubKey) {
			logger.Debug("Runtime Manager already has this identity: keeping it and its gears")
			return
		}
		if rtManager != nil {
			logger.Info("Stopping existing Runtime Manager for Identity Rotation")
			rtManager.Shutdown()
		}

		logger.Info("Initializing Runtime Manager", "id", nodeID, "name", nodeName)
		rtManager = rt.NewManager(nodeID, nodeName, managedBus, nodeGen, specMgr, opTimeout, convTimeout, handshakeInterval, cfg.Logging.Trace, cfg.Logging.Debug, pubKey)
		configureManager(rtManager, cfg, limits)
	}

	// Initial Init (might be 0/pending)
	keepRuntime := false // set when this session hands its gears to the next one
	if adopted {
		rtManager = incoming.runtime
		rtManager.SetBus(managedBus)
		logger.Info("Keeping the gears the previous session left running", "id", mID)
	} else {
		reinitRuntime(mID, helloName, gen)
	}
	defer func() {
		if rtManager != nil && !keepRuntime {
			rtManager.Shutdown()
		}
	}()

	// Generate unique session nonce for topic isolation
	nonceBytes := make([]byte, 4)
	_, _ = rand.Read(nonceBytes)
	sessionNonce := hex.EncodeToString(nonceBytes)

	// SCENARIO LOADING: Determined by Mixer after enrollment.

	// 3. Send Hello (If Connected)
	// helloName determined earlier

	hello := &fluxmsg.HelloPayload{
		Name:      helloName,
		Nonce:     sessionNonce,
		Secret:    secret,
		MachineID: mID,
		IP:        getRackIP(cfg),
		Port:      0,
		Version:   version.Version,
		Config:    map[string]any{"rack": cfg.Rack, "logging": cfg.Logging}, // Report runtime config
		Kind:      cfg.Rack.Kind,
	}

	reconnectCh := make(chan struct{}, 1)
	activationCh := make(chan []byte, 1)

	// 3.5 Wait for Passport (State Issuance)
	// We listen for [fluxrig.agent.enrollment.<name>.<nonce>]
	enrollTopic := fmt.Sprintf("flux.agent.enrollment.%s.%s", sanitizeSubjectToken(helloName), sanitizeSubjectToken(sessionNonce))
	logger.Info("Waiting for Passport...", "topic", enrollTopic)

	// Channel to signal graceful shutdown from callbacks
	shutdownCh := make(chan struct{}, 1)

	if busConnected {
		passportCh := make(chan *fluxmsg.HelloResponse, 1)

		sub, errSub := managedBus.Subscribe(enrollTopic, func(ctx context.Context, msg *fluxmsg.FluxMsg) error {
			// Parse HelloResponse
			resp, errParse := fluxmsg.ParseHelloResponse(msg.Data)
			if errParse != nil {
				logger.Error("Failed to parse enrollment response", "error", errParse)
				return errParse
			}
			logger.Info("Received Enrollment Response", "message", resp.Message, "status", resp.Status)

			select {
			case passportCh <- resp:
			default:
			}
			return nil
		})
		if errSub != nil {
			if transientBusError(errSub) {
				// The cluster is electing a leader or still forming, no Mixer
				// has provisioned the streams yet, or the connection moved to
				// another server under the request. Start the session again
				// rather than ending the Rack process.
				logger.Warn("Failed to subscribe to enrollment; JetStream or its streams are not available yet, starting the session again", "error", errSub)
				return ErrReconnect
			}
			logger.Error("Failed to subscribe to enrollment", "error", errSub)
			return errSub
		}

		defer func() { _ = sub.Unsubscribe() }()

		// Initial attempt
		if errSend := sendHello(managedBus, hello, gen); errSend != nil {
			logger.Error("Failed to send initial Hello", "error", errSend)
		} else {
			logger.Info("Sent Hello", "name", hello.Name)
		}

		// Enrollment Loop with Retries
		enrollTicker := time.NewTicker(enrollInterval)
		defer enrollTicker.Stop()
		reprovisioned := false

		enrollDeadline := time.After(enrollTimeout)

	enrollLoop:
		for {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-enrollDeadline:
				if waitsForPassport(cfg.Rack.MachineID) {
					// The deadline fires once; from here Hello goes out at the
					// heartbeat interval until a Passport arrives.
					logger.Warn("Enrollment Timeout. No Passport received. Hello is sent again at each heartbeat.",
						"name", hello.Name, "heartbeat", hbInterval)
					enrollTicker.Reset(hbInterval)
					continue enrollLoop
				} else {
					logger.Info("Resuming Session (Offline/Timeout)", "id", cfg.Rack.MachineID)
					// Resuming from saved passport - init telemetry with saved identity
					entityID := gen.NewEntityID(idgen.EntityRack)

					telCfg := telemetry.Config{
						ServiceName:         cfg.Telemetry.ServiceName,
						ServiceVersion:      version.Version,
						EntityID:            entityID,
						EntityName:          cfg.Base.Name,
						Component:           string(loggerPkg.TypeRack),
						BatchIntervalString: cfg.Telemetry.BatchInterval,
						BaseSubject:         cfg.Telemetry.BaseSubject,
						MaxBatchSize:        cfg.Telemetry.MaxBatchSize,
						TraceSampleRatio:    &cfg.Telemetry.TraceSampleRatio,
						Logging:             cfg.Logging,
						Store:               cfg.Store,
						Throttling:          cfg.Logging.Throttling,
						StdoutEnabled:       true,
						StdoutLevel:         logLevel(cfg),
						Metrics: telemetry.MetricsConfig{
							HostEnabled:    cfg.Telemetry.Metrics.HostEnabled,
							RuntimeEnabled: cfg.Telemetry.Metrics.RuntimeEnabled,
							BentoEnabled:   cfg.Telemetry.Metrics.BentoEnabled,
						},
					}

					if !cfg.Telemetry.Disabled {
						sDown, errInit := telemetry.Init(context.Background(), telCfg, natsBus, logBuffer, gen)
						if errInit != nil {
							logger.Warn("Failed to init telemetry (resume)", "error", errInit)
						} else {
							telShutdown = sDown
							// 4. Initialize Data Plane. Gears a previous session left running stay.
							if !adopted {
								rtManager = rt.NewManager(cfg.Rack.MachineID, cfg.Base.Name, natsBus, gen, specMgr, opTimeout, convTimeout, handshakeInterval, cfg.Logging.Trace, cfg.Logging.Debug, mixerPublicKey(statePath))
								configureManager(rtManager, cfg, limits)
							}
							if errStart := rtManager.Start(); errStart != nil {
								logger.Error("Failed to start runtime (resume)", "error", errStart)
							}
							logger = slog.Default().With("component", string(loggerPkg.TypeRack), "name", cfg.Base.Name)
							slog.SetDefault(logger)
							logger.Info("Telemetry Initialized (resume)", "id", cfg.Rack.MachineID, "name", cfg.Base.Name)
						}
					}
				}
				break enrollLoop

			case <-enrollTicker.C:
				if errSend := sendHello(managedBus, hello, gen); errSend != nil {
					logger.Error("Failed to re-send Hello", "error", errSend)
				} else {
					logger.Info("Sent Hello (Retry)", "name", hello.Name)
				}

			case resp := <-passportCh:
				// Process Passport if present
				if len(resp.Passport) > 0 {
					env := pki.StateEnvelope{}
					if errUnmarshal := cbor.Unmarshal(resp.Passport, &env); errUnmarshal != nil {
						logger.Error("Failed to unmarshal passport envelope", "error", errUnmarshal)
						return errUnmarshal
					}

					// Re-verify
					state, errVerify := verifyPassport(statePath, &env)
					if errVerify != nil {
						logger.Error("Passport invalid", "error", errVerify)
						return errVerify
					}

					logger.Info("Passport Verified", "id", state.MachineID, "name", state.Name)
					// Save path already calculated as statePath
					if errMk := os.MkdirAll(cfg.Base.StateDir, 0750); errMk != nil {
						return errMk
					}

					if errSave := env.Save(statePath); errSave != nil {
						logger.Error("Failed to save passport", "path", statePath, "error", errSave)
						return errSave
					}
					logger.Info("Passport Saved", "path", statePath)
					if errSecret := storePassportSecret(statePath, state.Secret); errSecret != nil {
						logger.Error("Failed to store the rack secret", "error", errSecret)
						return errSecret
					}
					mID = state.MachineID
					secret = rackSecret(statePath, state.Secret)

					if resp.Status == "active" {
						// INITIALIZE TELEMETRY WITH CONFIRMED IDENTITY
						newGen, _ := idgen.New(state.MachineID)
						newEntityID := newGen.NewEntityID(idgen.EntityRack)

						telCfg := telemetry.Config{
							ServiceName:         cfg.Telemetry.ServiceName,
							ServiceVersion:      version.Version,
							EntityID:            newEntityID,
							EntityName:          state.Name,
							Component:           string(loggerPkg.TypeRack),
							BatchIntervalString: cfg.Telemetry.BatchInterval,
							BaseSubject:         cfg.Telemetry.BaseSubject,
							MaxBatchSize:        cfg.Telemetry.MaxBatchSize,
							TraceSampleRatio:    &cfg.Telemetry.TraceSampleRatio,
							Logging:             cfg.Logging,
							Store:               cfg.Store,
							Throttling:          cfg.Logging.Throttling,
							StdoutEnabled:       true,
							StdoutLevel:         logLevel(cfg),
							Metrics: telemetry.MetricsConfig{
								HostEnabled:    cfg.Telemetry.Metrics.HostEnabled,
								RuntimeEnabled: cfg.Telemetry.Metrics.RuntimeEnabled,
								BentoEnabled:   cfg.Telemetry.Metrics.BentoEnabled,
							},
						}

						if cfg.Logging.Trace {
							telCfg.Logging.Level = "trace"
						}

						telBus := bus.NewNatsBus(cfg.Telemetry.StreamName)
						if errBus := telBus.Connect(cfg.Snake.URL, telemetryConnectOptions(cfg, clientName, connectTimeout, reconnectWait, inactiveThreshold, initialRetryWait, initialRetryAttempts, opTimeout)); errBus != nil {
							logger.Warn("Failed to connect telemetry bus", "error", errBus)
						} else {
							defer telBus.Close()
						}

						if !cfg.Telemetry.Disabled {
							sDown, errInit := telemetry.Init(context.Background(), telCfg, telBus, logBuffer, newGen)
							if errInit != nil {
								logger.Warn("Failed to init telemetry", "error", errInit)
							} else {
								telShutdown = sDown
								telBusCleanup = telBus
								logger = slog.Default().With(
									"component", string(loggerPkg.TypeRack),
									"name", state.Name,
								)
								slog.SetDefault(logger)
								reinitRuntime(state.MachineID, state.Name, newGen)
								isSessionActive = true
								runtimeStarted = true
							}
						}
					} else {
						logger.Info("Rack is PENDING adoption. Run 'fluxrig admin racks approve <ID>' to activate.", "id", mID)
						isSessionActive = false
					}
				} else if resp.Status == "denied" {
					mID, secret = handleEnrollmentDenial(logger, statePath, cfg, hello, managedBus, gen, resp.Message, &reprovisioned)
					// Keep waiting: a denial is not a terminal outcome when
					// it triggered a re-provisioning retry above (or when
					// the ticker's next retry might still succeed) — only a
					// real Passport, or the unreachable fallback below,
					// concludes enrollment.
					continue enrollLoop
				} else {
					logger.Warn("No passport received in HelloResponse?")
				}

				// STATUS HANDLING
				newStatus := resp.Status
				logger.Info("Current Status", "status", newStatus)
				break enrollLoop
			}
		}

		// ALWAYS Subscribe to Runtime Topics (Scenario & Notify)
		// We do this after enrollment attempt to ensure we have the final Identity (mID, helloName)
		// If enrollment updated them, good. If timeout, we use what we have.

		// 1. Notifications (Status/Commands)
		if mID != uuid.Nil {
			notifyTopic := fluxmsg.NotifySubject(helloName, mID)
			_, err = managedBus.Subscribe(notifyTopic, func(ctx context.Context, msg *fluxmsg.FluxMsg) error {
				hbResp, errParse := fluxmsg.ParseHeartbeatResponse(msg.Data)
				if errParse != nil {
					return errParse
				}
				// Handle Status/Command (Logic shared with enrollment response path?)
				// Simplified: Just log for now, full status sync is complex.
				if hbResp.Command != "" {
					logger.Info("Received Command", "cmd", hbResp.Command)
					if strings.HasPrefix(hbResp.Command, "set_log_level:") {
						level := strings.TrimPrefix(hbResp.Command, "set_log_level:")
						loggerPkg.SetLevel(logger, level)
						logger.Info("Log Level Dynamically Updated", "level", level)
					}
					if hbResp.Command == "agent:shutdown" {
						logger.Info("Received Shutdown Command via Heartbeat - Initiating Graceful Drain")
						gracefulDrain(rtManager, drainTimeout, logger)

						// Signal Main Loop to Exit (triggers defer cleanup)
						select {
						case shutdownCh <- struct{}{}:
						default:
						}
						return nil
					}
				}
				// Handle Passport Update (Adoption)
				if len(hbResp.Passport) > 0 {
					env := pki.StateEnvelope{}
					if errAdopt := cbor.Unmarshal(hbResp.Passport, &env); errAdopt != nil {
						logger.Error("Adoption: Failed to unmarshal passport envelope", "error", errAdopt)
					} else {
						// Verify
						state, errVerify := verifyPassport(statePath, &env)
						if errVerify != nil {
							if errors.Is(errVerify, pki.ErrPinMismatch) {
								logger.Error("Adoption: a different Mixer key signed this passport, not the pinned one. "+
									"If the Mixer rotated its key on purpose, delete the pinned key file to accept it. "+
									"If not, this Mixer is not the one this Rack trusts. Every future passport update "+
									"fails the same way until an operator deletes the file.",
									"pinned_key_file", pki.PinnedKeyPath(statePath), "error", errVerify)
							} else {
								logger.Error("Adoption: Passport invalid", "error", errVerify)
							}
						} else {
							// Save
							// The name is base.state_file, the same field the boot
							// path reads. Hardcoding it here wrote the passport
							// somewhere the next boot does not look, so a Rack
							// configured with any other name re-enrolled forever
							// and never came up offline. Reuses the outer statePath
							// (same expression) rather than recomputing it, which is
							// also what verifyPassport was just called with above.
							if errSave := env.Save(statePath); errSave != nil {
								logger.Error("Adoption: Failed to save passport", "path", statePath, "error", errSave)
							} else {
								if errSecret := storePassportSecret(statePath, state.Secret); errSecret != nil {
									logger.Error("Adoption: Failed to store the rack secret", "error", errSecret)
								}
								logger.Info("Received Updated Passport via Heartbeat", "id", state.MachineID, "name", state.Name)
								logger.Info("Adoption: Passport Saved", "path", statePath)

								// Check Status Change
								if currentStatus != "" && state.Status != currentStatus {
									logger.Info("Status Changed", "old", currentStatus, "new", state.Status)
									currentStatus = state.Status
								}

								// RECONNECT LOGIC:
								// We must reconnect if:
								// 1. Identity name/id changed (Standard rotation)
								// 2. We were previously PENDING and are now ACTIVE (Promotion)
								shouldReconnect := false
								if state.Name != cfg.Base.Name || state.MachineID != cfg.Rack.MachineID {
									logger.Info("Adoption: Identity Updated - Restarting Session for Telemetry Rotation", "old_name", cfg.Base.Name, "new_name", state.Name)
									shouldReconnect = true
								}

								if shouldReconnect {
									// Update config for next session
									cfg.Base.Name = state.Name
									cfg.Rack.MachineID = state.MachineID

									// Signal reconnect
									select {
									case reconnectCh <- struct{}{}:
									default:
									}
								} else if state.Status == "active" && !isSessionActive {
									logger.Info("Promotion: Rack promoted to ACTIVE - Triggering In-Place Activation")
									select {
									case activationCh <- hbResp.Passport:
									default:
									}
								} else {
									logger.Debug("Adoption: Session already active and identity matched, no rotation needed")
								}
							}
						}
					}
				}
				return nil
			})
			if err != nil {
				if transientBusError(err) {
					// Without this subscription the Rack would get no status,
					// command or passport for the whole session.
					logger.Warn("Failed to subscribe to notify; JetStream is not available yet, starting the session again", "error", err)
					return ErrReconnect
				}
				logger.Error("Failed to subscribe to notify", "error", err)
			} else {
				logger.Info("Listening for notifications", "topic", notifyTopic)
				// defer func() { _ = notifSub.Unsubscribe() }() // Lifetime of agent
			}
		}

		// 2. Scenario Updates
		// Topic: fluxrig.rack.{name}.scenario
		scenarioTopic := fluxmsg.SubjectScenarioPrefix + helloName + fluxmsg.SubjectScenarioSuffix
		_, err = managedBus.Subscribe(scenarioTopic, func(ctx context.Context, msg *fluxmsg.FluxMsg) error {
			payload, errParse := fluxmsg.ParseScenarioPayload(msg.Data)
			if errParse != nil {
				logger.Error("Failed to parse scenario payload", "error", errParse)
				return errParse
			}

			logger.Info("Received Scenario from Mixer",
				"name", payload.Name,
				"version", payload.Version,
				"rack", payload.RackName,
			)

			// File the specs the scenario names before applying it. A gear
			// resolves its spec against this rack's own store, so the artefacts
			// have to be there first; doing it after would mean the first apply
			// fails and only a retry succeeds.
			for _, artifact := range payload.Specs {
				if _, _, _, errSpec := specMgr.ImportContent(ctx, artifact.Content, artifact.Name, artifact.Tag); errSpec != nil {
					logger.Error("Failed to store spec sent with the scenario",
						"spec", artifact.URN(), "error", errSpec)
					return errSpec
				}
				logger.Info("Stored spec sent with the scenario", "spec", artifact.URN())
			}

			// Parse and apply the scenario
			var sc registry.Scenario
			if errParseSc := yaml.Unmarshal(payload.Scenario, &sc); errParseSc != nil {
				logger.Error("Failed to unmarshal scenario from payload", "error", errParseSc)
				return errParseSc
			}

			scenarios.mu.Lock()
			defer scenarios.mu.Unlock()

			delivery := bus.DeliveryOf(ctx)
			if scenarios.superseded(delivery) {
				logger.Info("Ignoring a scenario push older than the last one accepted", "name", payload.Name, "version", payload.Version)
				return nil
			}
			if isSessionActive {
				// The Mixer sends its scenario after the Rack has resumed its own copy.
				if scenarios.consumeResumed(payload.Scenario) && !payload.Reapply {
					runtimeStarted = true
					logger.Info("Scenario from the Mixer matches the one resumed from local state; gears keep running", "version", payload.Version)
					scenarios.accepted(delivery)
					return nil
				}
				if scenarios.keepsGears(payload) {
					logger.Info("Scenario from the Mixer is the one already running; gears keep running", "version", payload.Version)
					scenarios.accepted(delivery)
					return nil
				}
				// A wire whose consumer this Rack creates now starts at the
				// activation: what a Rack that applied it first sent is not
				// skipped here. A consumer that exists keeps its own place.
				if errApply := rtManager.ApplyScenarioAt(ctx, &sc, payload.ActivatedTime()); errApply != nil {
					scenarios.running = nil
					logger.Error("Failed to apply scenario", "error", errApply)
					return errApply
				}
				logger.Info("Scenario Applied Successfully", "version", payload.Version)
				runtimeStarted = true
				scenarios.applied(logger, payload)
				scenarios.accepted(delivery)
			} else {
				logger.Info("Rack Pending: Scenario Cached - Waiting for Promotion", "version", payload.Version)
				lastScenario = &sc
				pendingPayload = payload
				scenarios.accepted(delivery)
			}
			return nil
		})
		if err != nil {
			if transientBusError(err) {
				// Without this subscription the Rack would get no scenario for
				// the whole session.
				logger.Warn("Failed to subscribe to scenario topic; JetStream is not available yet, starting the session again", "error", err)
				return ErrReconnect
			}
			logger.Error("Failed to subscribe to scenario topic", "error", err)
		} else {
			logger.Info("Listening for scenario updates", "topic", scenarioTopic)
			// defer func() { _ = scenarioSub.Unsubscribe() }()
		}

		// Resume the scenario this Rack last applied, from its own copy, unless the
		// Mixer has already sent one. A Rack that is not active yet has none to resume.
		if isSessionActive && scenarios.resume(ctx, logger, rtManager, mID, helloName) {
			runtimeStarted = true
		}

	} else {
		logger.Info("Skipping Enrollment (Offline)")
	}

	// A Rack that started offline runs the saved scenario if it needs no bus, and keeps
	// probing the bus. When it answers, the next session joins the Mixer and takes the
	// gears over as they are, so a Mixer that comes back is found without a manual
	// restart and without stopping what the Rack is serving.
	rejoinCh := make(chan struct{}, 1)
	if !busConnected {
		if isSessionActive && scenarios.resumeWithoutBus(ctx, logger, rtManager, mID, helloName) {
			runtimeStarted = true
		} else {
			scenarios.announceWaiting(logger, mID, helloName)
		}
		stopWatch := startBusWatcher(ctx, cfg.Snake.URL, opts, cfg.Snake.StreamName, offlineRetryInterval, rejoinCh, logger)
		defer stopWatch()
	}

	// 4. Heartbeat Loop
	// Initial heartbeat
	if busConnected {
		if errHBInit := sendHeartbeat(ctx, managedBus, mID, secret, cfg, gen); errHBInit != nil {
			logger.Warn("Failed to send initial heartbeat", "error", errHBInit)
		}
	}

	logger.With("component", "RACK", "name", cfg.Base.Name).Info("Agent Running", "heartbeat", hbInterval)
	if isSessionActive {
		startKindRun(helloName, mID)
	}

	// 4.1 Setup Ticker for Heartbeats
	ticker := time.NewTicker(hbInterval)
	defer ticker.Stop()

	// 4.2 Local Cleanup Handler (Manual trigger for in-loop telemetry re-init)
	cleanupTelemetry := func() {
		if telShutdown != nil {
			sctx, c := context.WithTimeout(context.Background(), cleanupTimeout)
			defer c()
			_ = telShutdown(sctx)
			telShutdown = nil
		}
		if telBusCleanup != nil {
			telBusCleanup.Close()
			telBusCleanup = nil
		}
	}
	defer cleanupTelemetry()

	// Block forever
	// Heartbeat Loop (with reconnect handling)
	for {
		select {
		case <-ctx.Done():
			logger.Info("Signal Received. Shutting down Agent...", "signal", "SIGTERM/SIGINT")
			// Drain in-flight work before the deferred Shutdown() closes gears;
			// otherwise a plain kill/container stop drops every open ticket.
			gracefulDrain(rtManager, drainTimeout, logger)
			return nil
		case <-shutdownCh:
			logger.Info("Shutdown Command Received. Exiting Main Loop.")
			return nil
		case <-reconnectCh:
			return ErrReconnect
		case <-rejoinCh:
			*carry = sessionCarry{runtime: rtManager, specMgr: specMgr, scenarios: scenarios, machineID: mID, name: helloName}
			keepRuntime = true
			return ErrRejoin
		case passport := <-activationCh:
			// IN-PLACE PROMOTION
			if isSessionActive && runtimeStarted {
				continue
			}
			logger.Info("Executing In-Place Promotion")
			cleanupTelemetry()

			// Re-marshal passport to env for state extraction
			env := pki.StateEnvelope{}
			_ = cbor.Unmarshal(passport, &env)
			state, _ := verifyPassport(statePath, &env)

			// Initialize Telemetry
			newGen, _ := idgen.New(state.MachineID)
			newEntityID := newGen.NewEntityID(idgen.EntityRack)
			telCfg := telemetry.Config{
				ServiceName:         cfg.Telemetry.ServiceName,
				ServiceVersion:      version.Version,
				EntityID:            newEntityID,
				EntityName:          state.Name,
				Component:           string(loggerPkg.TypeRack),
				BatchIntervalString: cfg.Telemetry.BatchInterval,
				BaseSubject:         cfg.Telemetry.BaseSubject,
				MaxBatchSize:        cfg.Telemetry.MaxBatchSize,
				TraceSampleRatio:    &cfg.Telemetry.TraceSampleRatio,
				Logging:             cfg.Logging,
				Store:               cfg.Store,
				Throttling:          cfg.Logging.Throttling,
				StdoutEnabled:       true,
				StdoutLevel:         logLevel(cfg),
				Metrics: telemetry.MetricsConfig{
					HostEnabled:    cfg.Telemetry.Metrics.HostEnabled,
					RuntimeEnabled: cfg.Telemetry.Metrics.RuntimeEnabled,
					BentoEnabled:   cfg.Telemetry.Metrics.BentoEnabled,
				},
			}
			if cfg.Logging.Trace {
				telCfg.Logging.Level = "trace"
			}
			telBus := bus.NewNatsBus(cfg.Telemetry.StreamName)
			_ = telBus.Connect(cfg.Snake.URL, telemetryConnectOptions(cfg, clientName, connectTimeout, reconnectWait, inactiveThreshold, initialRetryWait, initialRetryAttempts, opTimeout))

			sDown, _ := telemetry.Init(context.Background(), telCfg, telBus, logBuffer, newGen)
			telShutdown = sDown
			telBusCleanup = telBus

			// MANDATORY Telemetry Handshake
			if errTel := telemetry.VerifyConnectivity(context.Background(), telBus, state.Name, convTimeout, handshakeInterval); errTel != nil {
				logger.Error("Telemetry convergence failure. Aborting promotion.", "error", errTel)
				cleanupTelemetry()
				continue // Retry on next heartbeat/activation
			}

			// Re-initialize Runtime
			reinitRuntime(state.MachineID, state.Name, newGen)

			logger = slog.Default().With("component", string(loggerPkg.TypeRack), "name", state.Name)
			slog.SetDefault(logger)
			logger.Info("In-Place Telemetry & Runtime Initialized")
			isSessionActive = true

			// Apply Cached Scenario (with mandatory convergence handshake)
			if lastScenario != nil {
				logger.Info("Applying Cached Scenario upon Promotion", "name", lastScenario.Meta.Name)
				if errApply := rtManager.ApplyScenarioAt(ctx, lastScenario, pendingPayload.ActivatedTime()); errApply != nil {
					logger.Error("Data-plane convergence failure. Aborting promotion.", "error", errApply)
					isSessionActive = false
					runtimeStarted = false
					continue
				}
				runtimeStarted = true
				scenarios.save(logger, pendingPayload)
			}

			logger.Info("In-Place Promotion Complete. Path is Hot.")
			isSessionActive = true
			startKindRun(state.Name, state.MachineID)
		case <-ticker.C:
			if busConnected {
				// We use current mID (might have changed after passport load)
				if err := sendHeartbeat(ctx, managedBus, mID, secret, cfg, gen); err != nil {
					logger.Warn("Failed to send heartbeat", "error", err)
				} else {
					logger.Debug("Sent Heartbeat", "mid", mID)
					// INSTRUMENTATION: Heartbeat Sent
					if ms := telemetry.GetMetrics(); ms != nil {
						ms.HeartbeatsSent.Add(ctx, 1)
						logger.Debug("Incremented heartbeats_sent metric")
					}
				}
			}
		}
	}
}

// waitsForPassport reports whether a Rack keeps enrolling after its Hello
// burst (rack.enrollment_timeout) ended unanswered. A Rack with no identity
// does: no Mixer has a record it can adopt, and a heartbeat without an
// identity is rejected. It keeps its session, so a Passport that a slow Mixer
// sends for one of the earlier Hellos still reaches it: a second Hello for the
// name that Passport registered is a name conflict, and it would never enroll.
// A Rack with an identity resumes from its saved Passport instead.
func waitsForPassport(machineID uuid.UUID) bool {
	return machineID == uuid.Nil
}

func sendHello(b bus.Bus, p *fluxmsg.HelloPayload, gen *idgen.IDGenerator) error {
	data, err := p.ToData()
	if err != nil {
		return err
	}

	msg := fluxmsg.New()
	msg.Data = data
	// Need to set src_id if we have it
	msg.SrcGearID = p.MachineID

	// Set FluxID
	id, _ := gen.NextFluxID()
	msg.FluxID = id

	// Hello is root span usually? Use Background or passed ctx?
	// Note: sendHello signature has no context. We can update it or use Background.
	// Since it's helper, let's use Background for now.
	return b.Publish(context.Background(), fluxmsg.SubjectAgentHello, msg)
}

// handleEnrollmentDenial drops a Rack's cached passport after the Mixer
// rejects it (its MachineID is unrecognized, e.g. an admin removed its
// registration) and re-provisions once as a new Zero-Config identity,
// instead of waiting out enrollTimeout and resuming offline with an
// identity the Mixer no longer knows. It returns the reset MachineID and
// secret, and whether a re-provisioning Hello has now been sent at least
// once (a caller-supplied true short-circuits a second immediate resend, so
// a genuine, persistent bootstrap-secret mismatch falls back to the normal
// ticker-paced retries instead of resending on every denial received).
func handleEnrollmentDenial(logger *slog.Logger, statePath string, cfg *config.RackConfig, hello *fluxmsg.HelloPayload, b bus.Bus, gen *idgen.IDGenerator, message string, reprovisioned *bool) (uuid.UUID, string) {
	logger.Warn("Registration denied; dropping cached identity", "message", message)
	if errRemove := os.Remove(statePath); errRemove != nil && !os.IsNotExist(errRemove) {
		logger.Error("Failed to remove stale passport", "path", statePath, "error", errRemove)
	}
	if errRemove := removeRackSecret(statePath); errRemove != nil {
		logger.Error("Failed to remove stale rack secret", "path", secretPath(statePath), "error", errRemove)
	}
	// The pinned Mixer key belongs to the file path, not to the old
	// identity. If the file stays, the old key still guards the new
	// identity's first passport. A Mixer key rotation makes this check
	// fail. From this file alone, a rotation looks the same as an attack.
	// So the new identity gets a fresh pin instead.
	pinPath := pki.PinnedKeyPath(statePath)
	if errRemove := os.Remove(pinPath); errRemove != nil && !os.IsNotExist(errRemove) {
		logger.Error("Failed to remove stale pinned Mixer key", "path", pinPath, "error", errRemove)
	}

	mID := uuid.Nil
	secret := cfg.Rack.BootstrapSecret
	hello.MachineID = mID
	hello.Secret = secret

	if !*reprovisioned {
		*reprovisioned = true
		if errSend := sendHello(b, hello, gen); errSend != nil {
			logger.Error("Failed to resend Hello after denial", "error", errSend)
		} else {
			logger.Info("Sent Hello (re-provisioning after denial)", "name", hello.Name)
		}
	}

	return mID, secret
}

func sendHeartbeat(ctx context.Context, b bus.Bus, mid uuid.UUID, secret string, cfg *config.RackConfig, gen *idgen.IDGenerator) error {
	stats := map[string]any{
		"goroutines": runtime.NumGoroutine(),
	}

	p := &fluxmsg.HeartbeatPayload{
		MachineID: mid,
		Secret:    secret,
		Stats:     stats,
		Config:    map[string]any{"rack": cfg.Rack, "logging": cfg.Logging},
	}

	data, err := p.ToData()
	if err != nil {
		return err
	}

	msg := fluxmsg.New()
	id, _ := gen.NextFluxID()
	msg.FluxID = id
	msg.Data = data
	msg.SrcGearID = mid

	return b.Publish(ctx, fluxmsg.SubjectAgentHeartbeat, msg)
}

// Config Path for Flag
var configPath string

var runCmd = &cobra.Command{
	Use:   "run",
	Short: "Start a Rack (same runtime as `rack`)",
	RunE: func(cmd *cobra.Command, args []string) error {
		var cfg *config.RackConfig
		var err error

		// 1. Load from Config File (if provided or default exists)
		if configPath != "" {
			cfg, err = config.LoadRack(configPath)
		} else {
			// Fallback to Env-based minimal load if no config file explicitly passed
			cfg, err = config.LoadRack("")
		}

		if err != nil {
			return fmt.Errorf("failed to load configuration: %w", err)
		}

		logger := setupLogger(cfg)
		// Buffer pre-telemetry logs for 1-to-1 parity
		bufHandler := telemetry.NewBufferHandler(logger.Handler())
		bufLogger := slog.New(bufHandler)
		slog.SetDefault(bufLogger)

		return RunAgent(cfg, bufLogger, bufHandler)
	},
}

// logLevel is the level of the Rack's log: logging.level, unless
// logging.trace or logging.debug overrides it. The log on stdout keeps it
// after enrollment too, when the telemetry handlers replace the first logger.
func logLevel(cfg *config.RackConfig) string {
	switch {
	case cfg.Logging.Trace:
		return "trace"
	case cfg.Logging.Debug:
		return "debug"
	}
	// Fallback to defaults handled in logger.New or parseLevel
	return cfg.Logging.Level
}

func setupLogger(cfg *config.RackConfig) *slog.Logger {
	// Standardized Logger Setup
	return loggerPkg.New(loggerPkg.Config{
		Level:      logLevel(cfg),
		EntityType: loggerPkg.TypeRack,
		Name:       "rack-agent",
		Writer:     os.Stdout,
	})
}

func init() {
	runCmd.Flags().StringVarP(&configPath, "config", "c", "", "Path to configuration file")
	rootCmd.AddCommand(runCmd)
}

func getRackIP(cfg *config.RackConfig) string {
	if cfg.Rack.IP != "" {
		return cfg.Rack.IP
	}
	return getLocalIP()
}

func getLocalIP() string {
	return netutil.LocalIPv4()
}
