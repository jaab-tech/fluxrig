// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package bus

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// publishQuietFor is how long the bus stays quiet about transient publish
// failures after it logs one.
const publishQuietFor = time.Minute

// publishLog logs the publishes that fail. A transient failure, while the
// server is away or too slow to answer, repeats with every publish of every
// caller until the connection is back, and each caller already reports what
// it lost or will send again. So the bus logs one such failure a minute,
// with how many it did not log, and logs every other failure.
type publishLog struct {
	mu      sync.Mutex
	last    time.Time
	skipped int
	now     func() time.Time
}

// transientPublish reports a failure that ends when the server answers again.
func transientPublish(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, nats.ErrTimeout) ||
		errors.Is(err, nats.ErrNoServers) ||
		errors.Is(err, nats.ErrConnectionClosed) ||
		errors.Is(err, nats.ErrConnectionReconnecting) ||
		errors.Is(err, nats.ErrReconnectBufExceeded) ||
		errors.Is(err, jetstream.ErrTooManyStalledMsgs) ||
		errors.Is(err, nats.ErrTooManyStalledMsgs) ||
		errors.Is(err, jetstream.ErrNoStreamResponse)
}

// failed logs one failed publish: msg names the operation, and attrs follow
// the subject and the error.
func (p *publishLog) failed(msg, subject string, err error, attrs ...any) {
	args := append([]any{"subject", subject, "error", err}, attrs...)
	switch {
	case errors.Is(err, context.Canceled):
		// The caller gave up first: nothing failed on the bus.
		slog.Debug(msg, args...)
	case transientPublish(err):
		p.mu.Lock()
		now := time.Now()
		if p.now != nil {
			now = p.now()
		}
		if !p.last.IsZero() && now.Sub(p.last) < publishQuietFor {
			p.skipped++
			p.mu.Unlock()
			slog.Debug(msg, args...)
			return
		}
		skipped := p.skipped
		p.last, p.skipped = now, 0
		p.mu.Unlock()
		slog.Warn(msg, append(args, "similar_not_logged", skipped)...)
	default:
		slog.Error(msg, args...)
	}
}
