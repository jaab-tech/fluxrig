// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package commands

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/registry"
)

// registerForTest registers run for the runner kind and removes it after the test.
func registerForTest(t *testing.T, run KindRunner) {
	t.Helper()
	RegisterKind(registry.KindRobotRunner, run)
	t.Cleanup(func() {
		kindsMu.Lock()
		delete(kinds, registry.KindRobotRunner)
		kindsMu.Unlock()
	})
}

func TestRegisterKind_Refuses(t *testing.T) {
	noop := func(context.Context, KindSession) error { return nil }
	assert.Panics(t, func() { RegisterKind("", noop) }, "the empty kind is a Rack")
	assert.Panics(t, func() { RegisterKind("gateway", noop) }, "a kind the Mixer refuses")
	assert.Panics(t, func() { RegisterKind(registry.KindRobotRunner, nil) }, "no runner")

	registerForTest(t, noop)
	assert.Panics(t, func() { RegisterKind(registry.KindRobotRunner, noop) }, "a second registration")
}

func TestCheckKind(t *testing.T) {
	assert.NoError(t, checkKind(""))
	assert.Error(t, checkKind("gateway"))
	assert.Error(t, checkKind(registry.KindRobotRunner), "no code registered in this binary")

	registerForTest(t, func(context.Context, KindSession) error { return nil })
	assert.NoError(t, checkKind(registry.KindRobotRunner))
}

// The runner gets the session, runs until stop, and stop waits for it.
func TestStartKind_RunsUntilStop(t *testing.T) {
	got := make(chan KindSession, 1)
	ended := make(chan struct{})
	registerForTest(t, func(ctx context.Context, s KindSession) error {
		got <- s
		<-ctx.Done()
		close(ended)
		return nil
	})

	id := uuid.New()
	ks := startKind(context.Background(), registry.KindRobotRunner, KindSession{Name: "runner-a", MachineID: id, Kind: registry.KindRobotRunner, Logger: slog.Default()})
	require.NotNil(t, ks)
	select {
	case s := <-got:
		assert.Equal(t, "runner-a", s.Name)
		assert.Equal(t, id, s.MachineID)
	case <-time.After(5 * time.Second):
		t.Fatal("the runner did not start")
	}

	ks.stop(5*time.Second, slog.Default())
	select {
	case <-ended:
	default:
		t.Fatal("stop returned before the runner ended")
	}
}

func TestStartKind_RackRunsNothing(t *testing.T) {
	assert.Nil(t, startKind(context.Background(), "", KindSession{Logger: slog.Default()}))
	var ks *kindSession
	ks.stop(time.Millisecond, slog.Default()) // a Rack's stop is a no-op
}
