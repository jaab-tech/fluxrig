// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"time"

	"github.com/jaab-tech/fluxrig/pkg/bus"
)

// WireConsumerPruner deletes the durable consumers of Rack wires that keep
// does not name, and returns the names it deleted.
type WireConsumerPruner interface {
	PruneWireConsumers(ctx context.Context, keep map[string]bool) ([]string, error)
}

// SetWireConsumerPruner gives the controller what deletes the consumers of
// wires that the active scenario no longer reads. Without one, those
// consumers stay until their inactivity limit
// (snake.wire_consumer_inactive_threshold on the Rack).
func (c *ScenarioController) SetWireConsumerPruner(p WireConsumerPruner) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pruner = p
}

// WireConsumers returns the names of the consumers that the active scenario's
// wires read through, on every Rack that can run it: the Racks it names, the
// ones its gears deploy to, and every Rack in the registry, for a gear that
// runs on every Rack.
func (c *ScenarioController) WireConsumers(ctx context.Context) (map[string]bool, error) {
	c.mu.Lock()
	s := c.active
	c.mu.Unlock()
	keep := map[string]bool{}
	if s == nil {
		return keep, nil
	}
	racks := map[string]bool{}
	for _, r := range s.Racks {
		racks[r.Name] = true
	}
	for _, t := range s.DeployTargets() {
		racks[t] = true
	}
	if c.racks != nil {
		listed, err := c.racks.List(ctx, "")
		if err != nil {
			return nil, fmt.Errorf("list the racks: %w", err)
		}
		for _, r := range listed {
			racks[r.Name] = true
		}
	}
	for rack := range racks {
		if rack == "" {
			continue
		}
		for _, w := range s.BusWires(rack) {
			keep[bus.WireConsumerName(rack, w.Subject, w.To)] = true
		}
	}
	return keep, nil
}

// PruneWireConsumers deletes the consumers of wires that the active scenario
// no longer reads. It does nothing without an active scenario: a Mixer that
// could not restore it does not know which consumers are still in use.
func (c *ScenarioController) PruneWireConsumers(ctx context.Context) error {
	c.mu.Lock()
	p, active := c.pruner, c.active
	c.mu.Unlock()
	if p == nil || active == nil {
		return nil
	}
	keep, err := c.WireConsumers(ctx)
	if err != nil {
		return err
	}
	_, err = p.PruneWireConsumers(ctx, keep)
	return err
}

// RunWireConsumerJanitor prunes the consumers of dropped wires every interval
// until ctx ends, while may reports true. A Rack still reads the consumer of a
// dropped wire until it applies the scenario that drops it, and the pruner
// leaves such a consumer alone, so one pass after an activation is not
// enough: a later one deletes it.
func (c *ScenarioController) RunWireConsumerJanitor(ctx context.Context, interval time.Duration, may func() bool) {
	if interval <= 0 {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if may != nil && !may() {
				continue
			}
			bounded, cancel := context.WithTimeout(ctx, interval)
			if err := c.PruneWireConsumers(bounded); err != nil {
				c.log.Warn("could not delete the consumers of dropped wires", "error", err)
			}
			cancel()
		}
	}
}
