// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package commands

import (
	"fmt"
	"time"

	"github.com/jaab-tech/fluxrig/pkg/config"
	rt "github.com/jaab-tech/fluxrig/pkg/runtime"
	"github.com/jaab-tech/fluxrig/pkg/tap"
)

// rackTimeouts are the durations a Rack session reads from its configuration and
// refuses to start without.
type rackTimeouts struct {
	cleanup           time.Duration
	drain             time.Duration
	convergence       time.Duration
	handshake         time.Duration
	subscriptionRetry time.Duration
	operation         time.Duration
	initialRetryWait  time.Duration
	offlineStart      time.Duration
	offlineRetry      time.Duration
	laneSend          time.Duration
	stopQuiesce       time.Duration
	handlerStopWait   time.Duration
	// outboxBackpressure: zero parks a live emission behind its subject's
	// backlog at once, without waiting; negative selects the default.
	outboxBackpressure time.Duration
	connect            time.Duration
	reconnectWait      time.Duration
	enrollTimeout      time.Duration
	enrollInterval     time.Duration
	heartbeat          time.Duration
	inactiveThreshold  time.Duration
	// wireInactive is snake.wire_consumer_inactive_threshold; 0 takes the
	// stream's maximum age.
	wireInactive time.Duration
	dlqPublish   time.Duration
	ackWait      time.Duration
	tapMaxTTL    time.Duration
	tapPairTTL   time.Duration
}

// The documented defaults from pkg/config's LoadRack, repeated here so a
// non-positive setting has something sane to fall back to instead of the zero
// value it parsed to. Keep these in sync with LoadRack's own k.Set calls: they
// name the same keys and must carry the same values, or a Rack that never sets
// one of these explicitly gets a different effective default than the one the
// documentation and LoadRack agree on.
const (
	defaultCleanupTimeout     = 2 * time.Second
	defaultDrainTimeout       = 35 * time.Second
	defaultConvergenceTimeout = 5 * time.Second
	defaultHandshakeInterval  = 500 * time.Millisecond
	defaultSubscriptionRetry  = 200 * time.Millisecond
	defaultOperationTimeout   = 5 * time.Second
	defaultConnectTimeout     = 10 * time.Second
	defaultReconnectWait      = 1 * time.Second
	defaultEnrollTimeout      = 15 * time.Second
	defaultEnrollInterval     = 2 * time.Second
	defaultHeartbeatInterval  = 30 * time.Second
	defaultInactiveThreshold  = 30 * time.Second
	defaultDLQPublishTimeout  = 5 * time.Second
	defaultAckWait            = 10 * time.Second
	defaultStopQuiesce        = 5 * time.Second
	defaultHandlerStopWait    = 5 * time.Second
)

// parseRackTimeouts reads them, and names the setting that is not a duration.
func parseRackTimeouts(cfg *config.RackConfig) (rackTimeouts, error) {
	var (
		out rackTimeouts
		err error
	)
	if out.cleanup, err = parseTimeout("rack.cleanup_timeout", cfg.Rack.CleanupTimeout, defaultCleanupTimeout); err != nil {
		return out, err
	}
	if out.drain, err = parseTimeout("rack.drain_timeout", cfg.Rack.DrainTimeout, defaultDrainTimeout); err != nil {
		return out, err
	}
	if out.convergence, err = parseTimeout("rack.convergence_timeout", cfg.Rack.ConvergenceTimeout, defaultConvergenceTimeout); err != nil {
		return out, err
	}
	// A non-positive handshake interval would reach time.NewTicker in
	// telemetry.VerifyConnectivity and panic; clamped like every other
	// interval below that ends up as a ticker's period.
	if out.handshake, err = parseTimeout("rack.handshake_interval", cfg.Rack.HandshakeInterval, defaultHandshakeInterval); err != nil {
		return out, err
	}
	if out.stopQuiesce, err = parseTimeout("rack.stop_quiesce_timeout", cfg.Rack.StopQuiesceTimeout, defaultStopQuiesce); err != nil {
		return out, err
	}
	// Empty or zero takes the tap package's default: no setting turns a tap
	// bound off.
	if out.tapMaxTTL, err = parseOptionalDuration("rack.tap.max_ttl", cfg.Rack.Tap.MaxTTL); err != nil {
		return out, err
	}
	if out.tapPairTTL, err = parseOptionalDuration("rack.tap.pair_ttl", cfg.Rack.Tap.PairTTL); err != nil {
		return out, err
	}
	if out.handlerStopWait, err = parseTimeout("rack.handler_stop_wait", cfg.Rack.HandlerStopWait, defaultHandlerStopWait); err != nil {
		return out, err
	}
	if out.subscriptionRetry, err = parseTimeout("snake.subscription_retry_wait", cfg.Snake.SubscriptionRetryWait, defaultSubscriptionRetry); err != nil {
		return out, err
	}
	// The bound on every gear Process call (runtime.go's wire handler): a
	// non-positive value here does not just misbehave once at startup, it
	// times out every single message the Rack processes.
	if out.operation, err = parseTimeout("snake.operation_timeout", cfg.Snake.OperationTimeout, defaultOperationTimeout); err != nil {
		return out, err
	}

	// "0s" is not a typo for these four: it is the documented sentinel that
	// turns off the initial-retry bound, the offline probe or the lane send
	// bound, and each of those call sites already treats zero (or less) as
	// "use my own built-in default" or "disable this". Clamping here would
	// silence that switch instead of respecting it, so these four keep the
	// plain parse with no floor.
	if out.initialRetryWait, err = time.ParseDuration(cfg.Snake.InitialRetryWait); err != nil {
		return out, fmt.Errorf("invalid snake.initial_retry_wait: %w", err)
	}
	if out.offlineStart, err = time.ParseDuration(cfg.Snake.OfflineStartTimeout); err != nil {
		return out, fmt.Errorf("invalid snake.offline_start_timeout: %w", err)
	}
	if out.offlineRetry, err = time.ParseDuration(cfg.Snake.OfflineRetryInterval); err != nil {
		return out, fmt.Errorf("invalid snake.offline_retry_interval: %w", err)
	}
	if out.laneSend, err = time.ParseDuration(cfg.Rack.LaneSendTimeout); err != nil {
		return out, fmt.Errorf("invalid rack.lane_send_timeout: %w", err)
	}
	// Zero is meaningful here too: park at once, as before backpressure.
	// A negative wait is a typo, not a setting.
	// Empty (a config built in code) selects the runtime's default.
	out.outboxBackpressure = -1
	if v := cfg.Rack.OutboxBackpressureTimeout; v != "" {
		if out.outboxBackpressure, err = time.ParseDuration(v); err != nil || out.outboxBackpressure < 0 {
			return out, fmt.Errorf("invalid rack.outbox_backpressure_timeout %q: want a duration of 0s or more", v)
		}
	}

	// These six used to be parsed ad hoc in runSession with the parse error
	// discarded outright, so a typo silently read as zero: connectTimeout=0
	// blocked the initial NATS dial forever instead of bounding it,
	// enrollInterval=0 and heartbeat=0 would panic their time.NewTicker, and
	// enrollTimeout=0 timed out enrollment on the first tick.
	if out.connect, err = parseTimeout("snake.connect_timeout", cfg.Snake.ConnectTimeout, defaultConnectTimeout); err != nil {
		return out, err
	}
	if out.reconnectWait, err = parseTimeout("snake.reconnect_wait", cfg.Snake.ReconnectWait, defaultReconnectWait); err != nil {
		return out, err
	}
	if out.enrollTimeout, err = parseTimeout("rack.enrollment_timeout", cfg.Rack.EnrollmentTimeout, defaultEnrollTimeout); err != nil {
		return out, err
	}
	if out.enrollInterval, err = parseTimeout("rack.enrollment_interval", cfg.Rack.EnrollmentInterval, defaultEnrollInterval); err != nil {
		return out, err
	}
	if out.heartbeat, err = parseTimeout("rack.heartbeat_interval", cfg.Rack.HeartbeatInterval, defaultHeartbeatInterval); err != nil {
		return out, err
	}
	// Same clamp runSession already applied by hand for exactly this one
	// setting (== 0 only); centralized here and extended to negative values.
	if out.inactiveThreshold, err = parseTimeout("snake.inactive_threshold", cfg.Snake.InactiveThreshold, defaultInactiveThreshold); err != nil {
		return out, err
	}
	if out.wireInactive, err = parseOptionalDuration("snake.wire_consumer_inactive_threshold", cfg.Snake.WireConsumerInactiveThreshold); err != nil {
		return out, err
	}
	if out.dlqPublish, err = parseTimeout("snake.dlq_publish_timeout", cfg.Snake.DLQPublishTimeout, defaultDLQPublishTimeout); err != nil {
		return out, err
	}
	if out.ackWait, err = parseTimeout("snake.ack_wait", cfg.Snake.AckWait, defaultAckWait); err != nil {
		return out, err
	}

	return out, nil
}

// parseTimeout parses raw as a duration, naming field in the error when it is not
// one. A value that parses but is not positive is replaced by def: left alone, a
// "0s" typo would fire whatever it bounds (a ticker, a per-message timeout, a
// connect deadline) instantly, or panic a ticker outright, rather than fail loudly
// at config-load time or do nothing.
func parseTimeout(field, raw string, def time.Duration) (time.Duration, error) {
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid %s: %w", field, err)
	}
	if d <= 0 {
		return def, nil
	}
	return d, nil
}

// parseOptionalDuration parses raw as a duration where 0 has a meaning of its
// own (a default resolved later), so it is kept instead of replaced. An empty
// value is 0; a negative one is an error.
func parseOptionalDuration(field, raw string) (time.Duration, error) {
	if raw == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid %s: %w", field, err)
	}
	if d < 0 {
		return 0, fmt.Errorf("invalid %s: %s is negative", field, raw)
	}
	return d, nil
}

// configureManager gives a new runtime Manager the settings of the Rack that
// it does not take in its constructor. Both places that build one call it, so
// a setting added here reaches every Manager.
func configureManager(m *rt.Manager, cfg *config.RackConfig, limits rackTimeouts) {
	m.SetLaneConfig(cfg.Rack.LaneQueueSize, limits.laneSend)
	m.SetStopConfig(limits.stopQuiesce, limits.handlerStopWait)
	m.SetControlQueueSize(cfg.Rack.ControlQueueSize)
	m.SetEventAckWait(limits.ackWait)
	_ = m.SetOutboxConfig(cfg.Rack.OutboxMaxMessages, cfg.Rack.OutboxDrainRetries, cfg.Rack.OutboxOrder) // order validated at startup
	m.SetOutboxBackpressure(limits.outboxBackpressure)
	m.SetTapConfig(tap.Config{
		AllowClear:     cfg.Rack.Tap.AllowClear,
		MaxTTL:         limits.tapMaxTTL,
		MaxRate:        cfg.Rack.Tap.MaxRate,
		MaxRecordBytes: cfg.Rack.Tap.MaxRecordBytes,
		PairTTL:        limits.tapPairTTL,
		MaxPending:     cfg.Rack.Tap.MaxPending,
	})
}
