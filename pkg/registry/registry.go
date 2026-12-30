// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package registry

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/jaab-tech/fluxrig/pkg/security"
)

var (
	ErrNotFound     = errors.New("entity not found")
	ErrNameConflict = errors.New("entity name already exists")
	// ErrBootstrapSecretMismatch is returned when a MachineID never seen
	// before (including one whose prior registration was removed) presents
	// a secret that is not the current bootstrap secret. Distinct from
	// ErrNameConflict so the caller can be told to drop its stale identity
	// and re-provision, rather than treated as a silent hijack attempt.
	ErrBootstrapSecretMismatch = errors.New("registration denied: invalid or missing bootstrap secret")

	// ErrNotLeaseHolder is returned when a control write is attempted on a
	// Mixer that does not hold the write lease. It lives here, not in the
	// store, so the forwarder can recognise it without importing the store.
	ErrNotLeaseHolder = errors.New("registry: this Mixer does not hold the write lease")

	// ErrUnknownLevel reports a minimum log level that is not a level.
	ErrUnknownLevel = errors.New("unknown log level: use TRACE, DEBUG, INFO, WARN or ERROR")

	// ErrTelemetryElsewhere is returned for a telemetry query when the Mixers
	// send the telemetry to the operator's collector and keep none.
	ErrTelemetryElsewhere = errors.New("telemetry is sent to the OpenTelemetry collector (observability.storage.type otlp): query it there")
)

// Rack represents a physical or virtual compute node.
type Rack struct {
	MachineID uuid.UUID `json:"machine_id"`
	Name      string    `json:"name"`
	Status    string    `json:"status"` // pending, active, inactive
	Version   string    `json:"version"`
	IP        string    `json:"ip"`
	Port      int       `json:"port"`
	// Secret never serializes: every management-API handler that encodes a
	// Rack (list, approve, ...) shares this struct, and none of them has a
	// legitimate reason to hand a bearer secret back over HTTP. A caller with
	// a real need for it (the enrollment controller, building a passport)
	// still reads the Go field directly; only marshaling is blocked. cbor:"-"
	// is explicit rather than relied on: fxamacker/cbor falls back to the
	// json tag when no cbor tag is present, which already covers this today,
	// but that is an implicit library behavior to lean on for a secret.
	Secret string `json:"-" cbor:"-"`
	// SecretHash is what the registry keeps of the secret: the hex SHA-256.
	// Secret itself is set only on the Rack a fresh registration returns,
	// the one moment the plaintext exists, so the first passport can carry
	// it. Everywhere else Secret is empty and a presented secret is checked
	// with SecretMatches.
	SecretHash string `json:"-" cbor:"-"`
	// Online reports whether a heartbeat arrived within the liveness TTL.
	// It is presence, separate from Status: a suspended Rack can be online,
	// an active one offline.
	Online      bool           `json:"online"`
	FirstSeen   time.Time      `json:"first_seen"`
	LastSeen    time.Time      `json:"last_seen"`
	UpdateCount int            `json:"update_count"`
	Stats       map[string]any `json:"stats"`
	Config      map[string]any `json:"config"`
	// Kind is empty for a Rack. A node of another kind enrolls, is approved,
	// suspended and removed like a Rack, and is never sent a scenario.
	Kind string `json:"kind,omitempty"`
}

// KindRobotRunner is the kind of a node that runs the Robot suites.
const KindRobotRunner = "robot-runner"

// AttrKind is the registry attribute that keeps the kind of a node.
const AttrKind = "kind"

// ValidKind reports whether a node may enroll with kind: a Rack (empty) or a
// kind the Mixer knows.
func ValidKind(kind string) bool {
	return kind == "" || kind == KindRobotRunner
}

// KindOf reads the kind from the attributes of a registry entry.
func KindOf(attrs map[string]any) string {
	k, _ := attrs[AttrKind].(string)
	return k
}

// KeepKind returns incoming with the kind of stored: a node keeps the kind of
// its first registration, so a Rack cannot enroll again as another kind, nor
// a node of another kind as a Rack.
func KeepKind(stored, incoming map[string]any) map[string]any {
	kind := KindOf(stored)
	if KindOf(incoming) == kind {
		return incoming
	}
	out := make(map[string]any, len(incoming)+1)
	for k, v := range incoming {
		out[k] = v
	}
	if kind == "" {
		delete(out, AttrKind)
	} else {
		out[AttrKind] = kind
	}
	return out
}

// ActiveScenario is the active-scenario pointer: which scenario is active,
// and the scenario as it was registered and pushed, entity IDs included. A
// restarted Mixer restores it from Content, so what it pushes to a Rack
// matches, byte for byte, what that Rack already runs.
type ActiveScenario struct {
	Name    string `json:"name"`
	Version string `json:"version"`
	Content []byte `json:"content,omitempty"`
	// ActivatedAt is when the scenario was activated, in Unix nanoseconds.
	// The Mixer sends it with every push, so a Rack that first creates the
	// consumer of a bus wire long after the activation starts it there.
	// Zero for a pointer written before the field existed.
	ActivatedAt int64 `json:"activated_at,omitempty"`
}

// HashSecret returns the form the registry stores a secret in: the hex
// SHA-256. A secret is 32 random bytes, so nothing about it is guessable and
// no salt or slow hash is needed.
func HashSecret(secret string) string {
	sum := sha256.Sum256([]byte(secret))
	return hex.EncodeToString(sum[:])
}

// SecretMatches reports whether presented hashes to storedHash, in constant
// time. An empty presented secret or an empty stored hash never matches.
func SecretMatches(storedHash, presented string) bool {
	if storedHash == "" || presented == "" {
		return false
	}
	return security.SecretsEqual(storedHash, HashSecret(presented))
}

// LogEntry represents a single telemetry log.
type LogEntry struct {
	Timestamp  time.Time      `json:"timestamp"`
	EntityName string         `json:"entity_name"`
	Severity   string         `json:"severity"`
	Body       string         `json:"body"`
	Attributes map[string]any `json:"attributes"`
}

// MetricEntry represents a single telemetry metric.
type MetricEntry struct {
	Timestamp  time.Time      `json:"timestamp"`
	EntityName string         `json:"entity_name"`
	Name       string         `json:"name"`
	Type       string         `json:"type"`
	Value      float64        `json:"value"`
	Attributes map[string]any `json:"attributes"`
}

// LogQuery defines filters for retrieving logs. Every filter that is set
// must match; the values inside one list are alternatives.
type LogQuery struct {
	Limit      int
	EntityName string
	MinLevel   string
	Since      time.Time
	Until      time.Time

	// Entities adds sources: a line of any of them matches. EntityName is
	// one more.
	Entities []string
	// Levels keeps these levels only (WARN also matches WARNING). It
	// combines with MinLevel.
	Levels []string
	// Text is found in the body or in the attributes, ignoring case.
	Text string
	// Attrs are attributes whose value as text contains Value, ignoring
	// case.
	Attrs []AttrMatch
	// MessageID matches the flux_id attribute, as a UUID or in the hex
	// form that older lines carry.
	MessageID string
	// TraceID matches the trace of the line.
	TraceID string
	// Order is one of LogOrders. Empty is the newest first.
	Order string
	// Offset skips that many lines of the order: the page.
	Offset int
}

// AttrMatch is one attribute filter of a LogQuery.
type AttrMatch struct {
	Key   string
	Value string
}

// The orders of a LogQuery. Lines of the same source or level keep the
// newest first.
const (
	LogOrderNewest = "newest"
	LogOrderOldest = "oldest"
	LogOrderSource = "source"
	LogOrderLevel  = "level"
)

// ErrBadLogQuery is a LogQuery filter that cannot be read.
var ErrBadLogQuery = errors.New("bad log query")

// DefaultLogWindow is how far back a log query reaches when it names no
// start.
const DefaultLogWindow = 24 * time.Hour

// LogCount is the number of logs of one entity at one severity.
type LogCount struct {
	EntityName string
	Severity   string
	Count      int64
}

// MetricQuery defines filters for retrieving metrics.
type MetricQuery struct {
	Limit      int
	EntityName string
	Name       string
	// Names adds metric names: a point of any of them matches. Name is one
	// more. With more than one name, Limit applies to each name, so a busy
	// metric does not crowd the others out of the answer.
	Names []string
	Since time.Time
	Until time.Time
}

// RegistryScenario represents an orchestrated workflow in the registry.
type RegistryScenario struct {
	EntityID  uuid.UUID `json:"entity_id"`
	Name      string    `json:"name"`
	Version   string    `json:"version"`
	GearCount int       `json:"gear_count"`
	WireCount int       `json:"wire_count"`
	Active    bool      `json:"active"`
}

// Registry defines the contract for identity and telemetry persistence.
type Registry interface {
	// Identity & Enrollment
	Register(ctx context.Context, machineID uuid.UUID, name string, secret string, ip string, port int, version string, config map[string]any, mixerID uuid.UUID) (*Rack, error)
	RegisterEntity(ctx context.Context, typeID uint8, machineID uuid.UUID, name string, secret string, ip string, port int, version string, config map[string]any, attrs map[string]any, mixerID uuid.UUID) (*Rack, error)
	Approve(ctx context.Context, id uuid.UUID, newName string) (*Rack, error)
	List(ctx context.Context, status string) ([]*Rack, error)
	Get(ctx context.Context, id uuid.UUID) (*Rack, error)
	Heartbeat(ctx context.Context, id uuid.UUID, stats map[string]any, config map[string]any) error
	HeartbeatEntity(ctx context.Context, typeID uint8, id uuid.UUID, stats map[string]any, config map[string]any) error
	Remove(ctx context.Context, id uuid.UUID) error
	RemoveByName(ctx context.Context, name string) error
	RemoveEntity(ctx context.Context, typeID uint8, id uuid.UUID) error
	UpdateStatus(ctx context.Context, id uuid.UUID, status string) error
	UpdateStatusEntity(ctx context.Context, typeID uint8, id uuid.UUID, status string) error
	SetAutoAdopt(enabled bool)
	SetBootstrapSecret(secret string)

	// Telemetry Queries
	QueryLogs(ctx context.Context, q LogQuery) ([]LogEntry, error)
	// LogStats counts the logs of q's window by entity and severity. It
	// ignores q.Limit.
	LogStats(ctx context.Context, q LogQuery) ([]LogCount, error)
	QueryMetrics(ctx context.Context, q MetricQuery) ([]MetricEntry, error)

	// Maintenance
	ClearScenarioEntities(ctx context.Context) error
}
