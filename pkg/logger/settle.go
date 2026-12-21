// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package logger

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// A process settles while its connections come up: after it starts, while a
// connection it depends on is down and for a grace after it comes back, and
// while it stops. A failure in that window is expected, so a settling handler
// writes an ERROR as a WARN, with its cause and settling=true. A failure that
// lasts past the grace is an ERROR again.
// DefaultErrorGrace is the default of logging.error_grace.
const DefaultErrorGrace = 30 * time.Second

var settle = struct {
	mu    sync.Mutex
	grace time.Duration
	until time.Time
	holds map[string]bool
}{holds: map[string]bool{}}

// SetGrace sets the grace (logging.error_grace) and starts the window of a
// start. A grace that is not positive turns the window off.
func SetGrace(grace time.Duration) {
	settle.mu.Lock()
	defer settle.mu.Unlock()
	settle.grace = grace
	settle.until = time.Now().Add(grace)
}

// Hold keeps the process settling until Release with the same key: a
// connection that is down, or a process that stops.
func Hold(key string) {
	settle.mu.Lock()
	defer settle.mu.Unlock()
	if settle.grace > 0 {
		settle.holds[key] = true
	}
}

// Release ends the hold of key. The process settles for the grace after it.
func Release(key string) {
	settle.mu.Lock()
	defer settle.mu.Unlock()
	if !settle.holds[key] {
		return
	}
	delete(settle.holds, key)
	if until := time.Now().Add(settle.grace); until.After(settle.until) {
		settle.until = until
	}
}

// Drop ends the hold of key with no grace: a gear that stops.
func Drop(key string) {
	settle.mu.Lock()
	defer settle.mu.Unlock()
	delete(settle.holds, key)
}

// HoldWhenDone holds the process settling once ctx is done: a stop never ends.
func HoldWhenDone(ctx context.Context) {
	go func() {
		<-ctx.Done()
		Hold("stopping")
	}()
}

// Settling says whether an ERROR at now is written as a WARN.
func Settling(now time.Time) bool {
	settle.mu.Lock()
	defer settle.mu.Unlock()
	return settle.grace > 0 && (len(settle.holds) > 0 || now.Before(settle.until))
}

// SettleHandler writes an ERROR as a WARN while the process settles.
type SettleHandler struct{ Next slog.Handler }

func (h SettleHandler) Enabled(ctx context.Context, l slog.Level) bool {
	return h.Next.Enabled(ctx, l)
}

func (h SettleHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.Level < slog.LevelError || r.Level >= slog.LevelError+4 || !Settling(r.Time) {
		return h.Next.Handle(ctx, r)
	}
	w := slog.NewRecord(r.Time, slog.LevelWarn, r.Message, r.PC)
	r.Attrs(func(a slog.Attr) bool {
		w.AddAttrs(a)
		return true
	})
	w.AddAttrs(slog.Bool("settling", true))
	return h.Next.Handle(ctx, w)
}

func (h SettleHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return SettleHandler{Next: h.Next.WithAttrs(attrs)}
}

func (h SettleHandler) WithGroup(name string) slog.Handler {
	return SettleHandler{Next: h.Next.WithGroup(name)}
}
