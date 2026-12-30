// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package commands

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/jaab-tech/fluxrig/pkg/bus"
	"github.com/jaab-tech/fluxrig/pkg/config"
	"github.com/jaab-tech/fluxrig/pkg/registry"
)

// KindSession is what the code of a node kind gets when the node's enrollment
// is active. The node enrolled, was approved, heartbeats and reconnects as a
// Rack does. It runs no scenario.
type KindSession struct {
	Name      string
	MachineID uuid.UUID
	Kind      string
	// Bus is the node's connection to the bus. Core() gives the core NATS
	// connection.
	Bus    bus.Bus
	Logger *slog.Logger
	Config *config.RackConfig
}

// KindRunner runs the work of a node kind until ctx ends. ctx ends when the
// session ends: on shutdown, on a new identity and when the bus comes back
// after a session without it. A new session calls the runner again.
type KindRunner func(ctx context.Context, s KindSession) error

var (
	kindsMu sync.RWMutex
	kinds   = map[string]KindRunner{}
)

// RegisterKind gives a node kind its code. A binary registers it in an init
// function. It panics on a kind the Mixer does not accept, on the empty kind
// (a Rack) and on a second registration of the same kind.
func RegisterKind(kind string, run KindRunner) {
	if kind == "" || !registry.ValidKind(kind) {
		panic(fmt.Sprintf("commands: cannot register node kind %q", kind))
	}
	if run == nil {
		panic(fmt.Sprintf("commands: node kind %q registered without a runner", kind))
	}
	kindsMu.Lock()
	defer kindsMu.Unlock()
	if _, dup := kinds[kind]; dup {
		panic(fmt.Sprintf("commands: node kind %q registered twice", kind))
	}
	kinds[kind] = run
}

func kindRunner(kind string) (KindRunner, bool) {
	kindsMu.RLock()
	defer kindsMu.RUnlock()
	run, ok := kinds[kind]
	return run, ok
}

// checkKind refuses a rack.kind that the Mixer does not accept or that this
// binary has no code for, before the node enrolls with it.
func checkKind(kind string) error {
	if kind == "" {
		return nil
	}
	if !registry.ValidKind(kind) {
		return fmt.Errorf("rack.kind %q is not a node kind", kind)
	}
	if _, ok := kindRunner(kind); !ok {
		return fmt.Errorf("rack.kind %q has no code in this binary", kind)
	}
	return nil
}

// kindSession runs the code of the node's kind for one session, once.
type kindSession struct {
	cancel context.CancelFunc
	done   chan struct{}
}

// startKind starts the runner of kind in its own goroutine, under a context
// that stop ends. It returns nil for a Rack.
func startKind(ctx context.Context, kind string, s KindSession) *kindSession {
	run, ok := kindRunner(kind)
	if !ok {
		return nil
	}
	kctx, cancel := context.WithCancel(ctx)
	ks := &kindSession{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(ks.done)
		s.Logger.Info("Starting the node kind", "kind", kind, "name", s.Name, "id", s.MachineID)
		if err := run(kctx, s); err != nil && kctx.Err() == nil {
			s.Logger.Error("The node kind stopped", "kind", kind, "error", err)
		}
	}()
	return ks
}

// stop ends the runner and waits for it, up to wait.
func (ks *kindSession) stop(wait time.Duration, logger *slog.Logger) {
	if ks == nil {
		return
	}
	ks.cancel()
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ks.done:
	case <-timer.C:
		logger.Warn("The node kind did not stop in time", "wait", wait)
	}
}
