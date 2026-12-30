// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package bus

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// While the server is away every publish fails the same way: the bus logs one
// such failure a minute, with the count it left out, and every failure of
// another kind.
func TestPublishLogKeepsTransientFailuresToOneAMinute(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo})))
	t.Cleanup(func() { slog.SetDefault(prev) })

	at := time.Date(2026, 12, 20, 16, 15, 0, 0, time.UTC)
	p := publishLog{now: func() time.Time { return at }}
	stalled := fmt.Errorf("publish: %w", jetstream.ErrTooManyStalledMsgs)
	for i := 0; i < 90; i++ { // a minute and a half, one failure a second
		p.failed("NATS Bus PublishRawBatch Failed", "flux.telemetry.rack-switch.logs", stalled)
		at = at.Add(time.Second)
	}
	p.failed("NATS Bus Publish Failed", "flux.telemetry.rack-switch.metrics", context.DeadlineExceeded)
	p.failed("NATS Bus Publish Failed", "flux.msg.x", context.Canceled)
	p.failed("NATS Bus Publish Failed", "flux.msg.x", errors.New("nats: maximum payload exceeded"))

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 3 {
		t.Fatalf("want 3 lines (first failure, one a minute later, the other kind), got %d:\n%s", len(lines), buf.String())
	}
	if !strings.Contains(lines[0], "level=WARN") || !strings.Contains(lines[0], "similar_not_logged=0") {
		t.Errorf("first line: %s", lines[0])
	}
	if !strings.Contains(lines[1], "level=WARN") || !strings.Contains(lines[1], "similar_not_logged=59") {
		t.Errorf("second line: %s", lines[1])
	}
	if !strings.Contains(lines[2], "level=ERROR") || !strings.Contains(lines[2], "maximum payload") {
		t.Errorf("third line: %s", lines[2])
	}
}
