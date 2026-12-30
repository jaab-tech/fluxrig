// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package telemetry

import (
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/jaab-tech/fluxrig/pkg/idgen"
)

// MetricType defines the kind of metric stored.
type MetricType string

const (
	MetricTypeCounter MetricType = "counter"
	MetricTypeGauge   MetricType = "gauge"
)

// EntityStats holds all metrics for a single entity (Router, Gear, etc).
type EntityStats struct {
	EntityID   uuid.UUID `json:"entity_id"`
	EntityName string    `json:"entity_name"`
	// The kind of entity, read from its ID: MIXER, RACK, GEAR, PORT_INPUT,
	// PORT_OUTPUT, WIRE or SNAKE. Empty when the ID names no kind.
	EntityType string                 `json:"entity_type" example:"GEAR"`
	LastUpdate time.Time              `json:"last_update"`
	Metrics    map[string]MetricValue `json:"metrics"`
	mu         sync.RWMutex
}

// MetricValue represents a single metric's current state.
type MetricValue struct {
	Name      string     `json:"name"`
	Type      MetricType `json:"type"`
	Value     float64    `json:"value"` // Float to support gauges and counters
	Timestamp time.Time  `json:"timestamp"`
}

// MetricsCache provides thread-safe access to in-memory metrics.
// It is designed for high-concurrency read/write (Many Racks -> One Mixer).
//
// SetGauges applies a batch under batchMu's write lock, and the readers take
// its read lock, so a reader sees all of a batch or none of it. Without this a
// reader could see a wire's count from one export next to its gear's count
// from the export before.
type MetricsCache struct {
	stats   sync.Map // map[uuid.UUID]*EntityStats
	batchMu sync.RWMutex
}

// GaugeUpdate is one gauge value in a batch given to SetGauges.
type GaugeUpdate struct {
	EntityID   uuid.UUID
	EntityName string
	EntityType string
	Name       string
	Value      float64
}

// NewMetricsCache creates a new in-memory cache.
func NewMetricsCache() *MetricsCache {
	return &MetricsCache{}
}

// UpdateCounter atomically increments a counter for an entity.
func (c *MetricsCache) UpdateCounter(entityID uuid.UUID, name string, delta int64, entityName, entityType string) {
	c.batchMu.RLock()
	defer c.batchMu.RUnlock()
	s := c.getOrCreateEntity(entityID, entityName, entityType)
	s.mu.Lock()
	defer s.mu.Unlock()

	val, exists := s.Metrics[name]
	if !exists {
		val = MetricValue{
			Name: name,
			Type: MetricTypeCounter,
		}
	}
	val.Value += float64(delta)
	val.Timestamp = time.Now().UTC()
	s.Metrics[name] = val
	s.LastUpdate = val.Timestamp
}

// SetGauge atomically sets a gauge value for an entity.
func (c *MetricsCache) SetGauge(entityID uuid.UUID, name string, value float64, entityName, entityType string) {
	c.batchMu.RLock()
	defer c.batchMu.RUnlock()
	c.setGauge(GaugeUpdate{EntityID: entityID, EntityName: entityName, EntityType: entityType, Name: name, Value: value}, time.Now().UTC())
}

// SetGauges sets every gauge in updates as one step: a reader sees all of
// them or none, and they share one timestamp.
func (c *MetricsCache) SetGauges(updates []GaugeUpdate) {
	if len(updates) == 0 {
		return
	}
	c.batchMu.Lock()
	defer c.batchMu.Unlock()
	now := time.Now().UTC()
	for _, u := range updates {
		c.setGauge(u, now)
	}
}

func (c *MetricsCache) setGauge(u GaugeUpdate, at time.Time) {
	s := c.getOrCreateEntity(u.EntityID, u.EntityName, u.EntityType)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Metrics[u.Name] = MetricValue{
		Name:      u.Name,
		Type:      MetricTypeGauge,
		Value:     u.Value,
		Timestamp: at,
	}
	s.LastUpdate = at
}

// GetStats returns a snapshot of metrics for a specific entity.
func (c *MetricsCache) GetStats(entityID uuid.UUID) *EntityStats {
	c.batchMu.RLock()
	defer c.batchMu.RUnlock()
	v, ok := c.stats.Load(entityID)
	if !ok {
		return nil
	}
	s := v.(*EntityStats)

	// Create a read-only snapshot
	s.mu.RLock()
	defer s.mu.RUnlock()

	snapshot := &EntityStats{
		EntityID:   s.EntityID,
		EntityName: s.EntityName,
		EntityType: s.EntityType,
		LastUpdate: s.LastUpdate,
		Metrics:    make(map[string]MetricValue, len(s.Metrics)),
	}
	for k, v := range s.Metrics {
		snapshot.Metrics[k] = v
	}
	return snapshot
}

// GetAllStats returns a snapshot of all entities.
func (c *MetricsCache) GetAllStats() []*EntityStats {
	c.batchMu.RLock()
	defer c.batchMu.RUnlock()
	var results []*EntityStats
	c.stats.Range(func(key, value interface{}) bool {
		s := value.(*EntityStats)
		s.mu.RLock()
		snapshot := &EntityStats{
			EntityID:   s.EntityID,
			EntityName: s.EntityName,
			EntityType: s.EntityType,
			LastUpdate: s.LastUpdate,
			Metrics:    make(map[string]MetricValue, len(s.Metrics)),
		}
		for k, v := range s.Metrics {
			snapshot.Metrics[k] = v
		}
		s.mu.RUnlock()
		results = append(results, snapshot)
		return true
	})
	return results
}

// internal helper
func (c *MetricsCache) getOrCreateEntity(id uuid.UUID, name, eType string) *EntityStats {
	v, ok := c.stats.Load(id)
	if ok {
		existing := v.(*EntityStats)
		// Update name if it was "pending" or empty and we now have a real name
		if name != "" && name != "pending" && (existing.EntityName == "" || existing.EntityName == "pending") {
			existing.mu.Lock()
			existing.EntityName = name
			if eType != "" {
				existing.EntityType = eType
			}
			existing.mu.Unlock()
		}
		return existing
	}

	// The exporters do not send the type of an entity, but its ID carries
	// it: every entity ID is made by idgen with its type.
	if eType == "" {
		if t, ok := idgen.TypeOf(id); ok {
			eType = t.String()
		}
	}

	// Double-check locking not strictly needed with sync.Map LoadOrStore
	newStats := &EntityStats{
		EntityID:   id,
		EntityName: name,
		EntityType: eType,
		Metrics:    make(map[string]MetricValue),
	}
	actual, _ := c.stats.LoadOrStore(id, newStats)
	return actual.(*EntityStats)
}

// Atomic helpers if we wanted lock-free updates (future opt),
// currently using mutex per entity is simpler for specific metric maps.
