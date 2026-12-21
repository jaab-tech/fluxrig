// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package mixer

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/idgen"
)

type presenceLog struct {
	mu    sync.Mutex
	types map[uint8]int
}

func (p *presenceLog) HeartbeatEntity(_ context.Context, typeID uint8, _ uuid.UUID, _, _ map[string]any) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.types[typeID]++
	return nil
}

func (p *presenceLog) count(t uint8) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.types[t]
}

// The Mixer and its Snake renew their presence while the Mixer runs, and stop
// when it stops.
func TestRenewSelfPresence(t *testing.T) {
	rec := &presenceLog{types: map[uint8]int{}}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		renewSelfPresence(ctx, rec, uuid.New(), 10*time.Millisecond, time.Now(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	}()
	require.Eventually(t, func() bool {
		return rec.count(uint8(idgen.EntityMixer)) >= 3 && rec.count(uint8(idgen.EntitySnake)) >= 3
	}, 5*time.Second, 5*time.Millisecond)
	cancel()
	<-done
}
