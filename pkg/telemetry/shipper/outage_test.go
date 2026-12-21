// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package shipper

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// One outage of the bus makes a line when it starts, one a minute while it
// lasts, and one when it ends: not a line for each try a second.
func TestOutageLogsItsStartEachMinuteAndItsEnd(t *testing.T) {
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })

	var o outage
	start := time.Date(2026, 12, 20, 16, 15, 0, 0, time.UTC)
	refused := errors.New("nats: stalled with too many outstanding async published messages")
	for i := 0; i < 150; i++ { // two and a half minutes of tries, one a second
		o.fail(start.Add(time.Duration(i)*time.Second), refused)
	}
	o.recovered(start.Add(150 * time.Second))
	o.recovered(start.Add(151 * time.Second)) // the bus keeps taking them: nothing more

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 4 {
		t.Fatalf("want 4 lines (start, two reminders, end), got %d:\n%s", len(lines), buf.String())
	}
	if !strings.Contains(lines[0], "level=WARN") || !strings.Contains(lines[0], "cannot ship the logs") {
		t.Errorf("first line: %s", lines[0])
	}
	if !strings.Contains(lines[2], "for=2m0s") || !strings.Contains(lines[2], "tries=121") {
		t.Errorf("second reminder: %s", lines[2])
	}
	if !strings.Contains(lines[3], "level=INFO") || !strings.Contains(lines[3], "after=2m30s") || !strings.Contains(lines[3], "tries=150") {
		t.Errorf("last line: %s", lines[3])
	}

	// A new outage starts its own count.
	buf.Reset()
	o.fail(start.Add(time.Hour), refused)
	if !strings.Contains(buf.String(), "cannot ship the logs") {
		t.Errorf("a new outage is not reported: %s", buf.String())
	}
}
