// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package config

import (
	"fmt"

	"github.com/google/uuid"
	"github.com/knadh/koanf/parsers/toml"
	"github.com/knadh/koanf/providers/env"
	"github.com/knadh/koanf/providers/file"
	"github.com/knadh/koanf/v2"
)

// RackConfig defines the startup configuration for a Rack instance.
type RackConfig struct {
	Base      BaseConfig      `koanf:"base"`
	Logging   LoggingConfig   `koanf:"logging"`
	Store     StoreConfig     `koanf:"store"`
	Rack      RackSettings    `koanf:"rack"`
	Telemetry TelemetryConfig `koanf:"telemetry"`
	Snake     SnakeConfig     `koanf:"snake"`
}

// RackSettings defines identity and lifecycle timeouts.
type RackSettings struct {
	NamePrefix string `koanf:"name_prefix"`
	// Kind is empty for a Rack. A node of another kind enrolls with it, runs
	// no scenario, and runs the code this binary registers for the kind once
	// its enrollment is active. "robot-runner" is the only other kind.
	Kind               string    `koanf:"kind" example:"robot-runner"`
	MachineID          uuid.UUID `koanf:"-"` // Runtime only: set via Passport or Mixer assignment
	IP                 string    `koanf:"ip" example:"10.0.0.5"`
	ConvergenceTimeout string    `koanf:"convergence_timeout"`
	HandshakeInterval  string    `koanf:"handshake_interval"`
	HeartbeatInterval  string    `koanf:"heartbeat_interval"`
	CleanupTimeout     string    `koanf:"cleanup_timeout"`
	// DrainTimeout bounds a graceful stop (SIGTERM or shutdown command). It
	// must exceed the largest gear ticket TTL so in-flight work can complete
	// or time out before the process exits. Default 35s (> a 30s switch TTL).
	DrainTimeout string `koanf:"drain_timeout"`
	// LaneQueueSize is how many messages each wire inside the Rack can hold in memory
	// between the gear that emits and the gear that consumes. LaneSendTimeout is how
	// long an emitting gear waits for room in a full queue before it gets an error.
	LaneQueueSize   int    `koanf:"lane_queue_size" example:"1024"`
	LaneSendTimeout string `koanf:"lane_send_timeout" example:"5s"`
	// StopQuiesceTimeout bounds how long a scenario reload or a shutdown waits for
	// the hot lane to empty before it stops the gears. HandlerStopWait bounds how
	// long removing a wire waits for a handler that is still running.
	StopQuiesceTimeout string `koanf:"stop_quiesce_timeout" example:"5s"`
	HandlerStopWait    string `koanf:"handler_stop_wait" example:"5s"`
	// ControlQueueSize is how many commands each gear holds before it reads them.
	// A command that finds the queue full is dropped and logged.
	ControlQueueSize int `koanf:"control_queue_size" example:"100"`
	// OutboxMaxMessages caps how many bus-bound emissions wait in memory
	// while the bus is down. When full the oldest entry is dropped and
	// counted; the emitting gear is never blocked.
	OutboxMaxMessages int `koanf:"outbox_max_messages" example:"10000"`
	// OutboxDrainRetries is how many more times the drain tries a parked
	// emission the bus refuses before it moves on and leaves it parked for
	// the next drain. A refused emission is never dropped: only one the bus
	// marks as invalid is.
	OutboxDrainRetries int `koanf:"outbox_drain_retries" example:"3"`
	// OutboxOrder is the drain order: "subject" (default) never forwards an
	// emission ahead of an older one on the same subject, and "none" forwards
	// whatever the bus takes as it takes it.
	OutboxOrder string `koanf:"outbox_order" example:"subject"`
	// OutboxBackpressureTimeout is how long a live emission waits for older
	// parked messages on its subject to drain while the bus is up, before it
	// parks behind them. With "subject" order it cannot go first, and parking
	// it under load fills the outbox until the cap drops messages. "0s" parks
	// at once. With the bus down nothing waits.
	OutboxBackpressureTimeout string `koanf:"outbox_backpressure_timeout" example:"1s"`
	EnrollmentTimeout         string `koanf:"enrollment_timeout"`
	EnrollmentInterval        string `koanf:"enrollment_interval"`
	MaxHops                   int    `koanf:"max_hops"`
	MaxPayloadSize            int    `koanf:"max_payload_size"`
	// BootstrapSecret is the shared secret this Rack presents on its very
	// first Hello, before it has a Passport of its own. It must match the
	// Mixer's enrollment.bootstrap_secret, which defaults to the same
	// "fluxrig" value so Zero-Config enrollment keeps working with neither
	// side configured. Once enrolled, the Rack presents the per-Rack secret
	// from its Passport instead; this value only matters for that first
	// contact. Never serialized.
	BootstrapSecret string `koanf:"bootstrap_secret" json:"-" cbor:"-" example:"fluxrig"`
	// Tap bounds the taps of this Rack: copies of the messages of one gear,
	// made while somebody looks.
	Tap TapSettings `koanf:"tap"`
}

// TapSettings bounds the taps of a Rack.
type TapSettings struct {
	// AllowClear lets a tap carry values that are not masked. Off by default.
	// Turn it on only on a Rack that handles synthetic data: the Mixer can ask
	// for a clear tap, but only this setting allows it.
	AllowClear bool `koanf:"allow_clear" example:"false"`
	// MaxTTL caps the time to live of a tap. A tap that nobody renews stops.
	MaxTTL string `koanf:"max_ttl" example:"10m"`
	// MaxRate is how many records one tap publishes per second. Over it, the
	// Rack drops records and says how many in the next one.
	MaxRate int `koanf:"max_rate" example:"200"`
	// MaxRecordBytes caps the size of one record. A bigger record loses the
	// CBOR bytes of its envelope, then its raw frame, then its envelope, then
	// its fields.
	MaxRecordBytes int `koanf:"max_record_bytes" example:"65536"`
	// PairTTL is how long a tapped request waits for its reply to pair with it.
	PairTTL string `koanf:"pair_ttl" example:"60s"`
	// MaxPending caps the tapped requests that wait for a reply.
	MaxPending int `koanf:"max_pending" example:"10000"`
}

// LoadRack reads configuration from a TOML file and Environment Variables.
// Priority: Env > File > Defaults. If path is empty, it returns the default configuration.
func LoadRack(path string) (*RackConfig, error) {
	k := koanf.New(".")

	// 1. Defaults
	_ = k.Set("base.state_dir", "./data")
	_ = k.Set("base.state_file", "rack.flux")
	_ = k.Set("base.scenario_file", "scenario.flux")

	_ = k.Set("logging.level", "info")
	_ = k.Set("logging.filename", "logs/fluxrig.log")
	_ = k.Set("logging.max_size_mb", 100)
	_ = k.Set("logging.max_backups", 7)
	_ = k.Set("logging.compress", true)
	_ = k.Set("logging.error_grace", "30s")
	_ = k.Set("logging.throttling.enabled", true)
	_ = k.Set("logging.throttling.rate", 500.0)
	_ = k.Set("logging.throttling.burst", 50)

	_ = k.Set("telemetry.service_name", "flux.rack")
	_ = k.Set("telemetry.batch_interval", "5s")
	_ = k.Set("telemetry.base_subject", "flux.telemetry")
	_ = k.Set("telemetry.max_batch_size", 512)
	_ = k.Set("telemetry.trace_sample_ratio", 1.0)
	_ = k.Set("telemetry.stream_name", "flux-telemetry")

	_ = k.Set("store.dir", "./data")
	_ = k.Set("store.wal_max_size_mb", 500)

	_ = k.Set("rack.name_prefix", "node-")
	_ = k.Set("rack.cleanup_timeout", "2s")
	_ = k.Set("rack.drain_timeout", "35s")
	_ = k.Set("rack.convergence_timeout", "5s")
	_ = k.Set("rack.handshake_interval", "500ms")
	_ = k.Set("rack.lane_queue_size", 1024)
	_ = k.Set("rack.lane_send_timeout", "5s")
	_ = k.Set("rack.stop_quiesce_timeout", "5s")
	_ = k.Set("rack.handler_stop_wait", "5s")
	_ = k.Set("rack.control_queue_size", 100)
	_ = k.Set("rack.outbox_max_messages", 10000)
	_ = k.Set("rack.outbox_drain_retries", 3)
	_ = k.Set("rack.outbox_order", "subject")
	_ = k.Set("rack.outbox_backpressure_timeout", "1s")
	_ = k.Set("rack.heartbeat_interval", "30s")
	_ = k.Set("rack.enrollment_timeout", "15s")
	_ = k.Set("rack.enrollment_interval", "2s")
	_ = k.Set("rack.max_hops", 64)
	_ = k.Set("rack.max_payload_size", 2*1024*1024) // 2MB
	_ = k.Set("rack.bootstrap_secret", "fluxrig")
	_ = k.Set("rack.tap.allow_clear", false)
	_ = k.Set("rack.tap.max_ttl", "10m")
	_ = k.Set("rack.tap.max_rate", 200)
	_ = k.Set("rack.tap.max_record_bytes", 65536)
	_ = k.Set("rack.tap.pair_ttl", "60s")
	_ = k.Set("rack.tap.max_pending", 10000)

	_ = k.Set("snake.url", "nats://localhost:4222")
	_ = k.Set("snake.domain", "flux")
	_ = k.Set("snake.cluster_name", "flux")
	_ = k.Set("snake.stream_name", "flux-msg")
	_ = k.Set("snake.connect_timeout", "10s")
	_ = k.Set("snake.reconnect_wait", "1s")
	_ = k.Set("snake.ping_interval", DefaultPingInterval)
	_ = k.Set("snake.max_pings_out", DefaultMaxPingsOut)
	_ = k.Set("snake.ack_wait", DefaultAckWait)
	_ = k.Set("snake.operation_timeout", "5s")
	_ = k.Set("snake.subscription_retry_wait", "200ms")
	_ = k.Set("snake.subscription_retry_attempts", 5)
	_ = k.Set("snake.inactive_threshold", "30s")
	_ = k.Set("snake.wire_consumer_inactive_threshold", "0s")
	_ = k.Set("snake.convergence_delay", "100ms")
	_ = k.Set("snake.initial_retry_wait", "500ms")
	_ = k.Set("snake.initial_retry_attempts", 10)
	_ = k.Set("snake.offline_start_timeout", "3s")
	_ = k.Set("snake.offline_retry_interval", "5s")
	_ = k.Set("snake.dlq_enabled", true)
	_ = k.Set("snake.dlq_subject", "flux.dlq")
	_ = k.Set("snake.dlq_publish_timeout", "5s")
	_ = k.Set("snake.failover_after", 2)
	_ = k.Set("snake.consumer_replicas", 0)
	_ = k.Set("snake.consumer_missed_heartbeats", 2)

	// 2. Load from File
	if path != "" {
		if err := k.Load(file.Provider(path), toml.Parser()); err != nil {
			return nil, err
		}
		// The file's own keys are validated separately from the merged set,
		// because the FLUXRIG_ environment namespace also carries process
		// control variables that are not configuration (FLUXRIG_BIN_DIR and
		// the test harness's own switches). Only a key the operator wrote in
		// the file is a candidate for a typo.
		if err := validateKnownKeys(k, RackConfig{}); err != nil {
			return nil, err
		}
	}

	// 3. Environment Variables (FLUXRIG_ prefix)
	// rack_bus_/bus_ is a legacy alias into "snake.", from before the Snake
	// was named that; it is not part of RackConfig's own shape, so it stays
	// a prefix alias rather than something the struct's own tags can find.
	err := k.Load(env.Provider("FLUXRIG_", ".", newEnvKeyMapper(RackConfig{}, map[string]string{
		"rack_bus_": "snake",
		"bus_":      "snake",
	})), nil)

	if err != nil {
		return nil, err
	}

	// 4. Backward Compatibility: Map rack.bus to snake
	if k.Exists("rack.bus.url") {
		_ = k.Set("snake.url", k.String("rack.bus.url"))
		if k.Exists("rack.bus.domain") {
			_ = k.Set("snake.domain", k.String("rack.bus.domain"))
		}
		if k.Exists("rack.bus.stream_name") {
			_ = k.Set("snake.stream_name", k.String("rack.bus.stream_name"))
		}
		if k.Exists("rack.bus.root_ca_file") {
			_ = k.Set("snake.root_ca_file", k.String("rack.bus.root_ca_file"))
		}
		if k.Exists("rack.bus.insecure_skip_verify") {
			_ = k.Set("snake.insecure_skip_verify", k.Bool("rack.bus.insecure_skip_verify"))
		}
	}

	// Map store.state_file to base.state_file (Always override if store.state_file is present in File/Env)
	if k.Exists("store.state_file") {
		_ = k.Set("base.state_file", k.String("store.state_file"))
	}
	if k.Exists("store.scenario_file") {
		_ = k.Set("base.scenario_file", k.String("store.scenario_file"))
	}

	var cfg RackConfig
	if err := cfg.Unmarshal(k); err != nil {
		return nil, err
	}

	// Fail fast on a duration that does not parse: it would otherwise reach a
	// consumer that discards the parse error and treats zero as real.
	if err := validateDurations(&cfg); err != nil {
		return nil, err
	}

	if err := cfg.Snake.validatePings(); err != nil {
		return nil, err
	}
	if err := cfg.Snake.validateAckWait(); err != nil {
		return nil, err
	}
	if err := cfg.Telemetry.validateTraceSampleRatio(); err != nil {
		return nil, err
	}
	if cfg.Snake.ConsumerReplicas < 0 {
		return nil, fmt.Errorf("snake.consumer_replicas must not be negative, got %d", cfg.Snake.ConsumerReplicas)
	}
	if cfg.Snake.ConsumerMissedHeartbeats < 1 {
		return nil, fmt.Errorf("snake.consumer_missed_heartbeats must be at least 1, got %d", cfg.Snake.ConsumerMissedHeartbeats)
	}
	if cfg.Snake.FailoverAfter < 0 {
		return nil, fmt.Errorf("snake.failover_after must not be negative, got %d", cfg.Snake.FailoverAfter)
	}

	// 5. Final fallback for fields that don't map perfectly via koanf tags
	if cfg.Base.Name == "" {
		cfg.Base.Name = k.String("rack.name")
	}
	if cfg.Base.StateDir == "" {
		cfg.Base.StateDir = k.String("store.dir")
	}

	return &cfg, nil
}
