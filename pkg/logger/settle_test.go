// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package logger

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func resetSettle(t *testing.T) {
	t.Helper()
	reset := func() {
		settle.mu.Lock()
		defer settle.mu.Unlock()
		settle.grace, settle.until, settle.holds = 0, time.Time{}, map[string]bool{}
	}
	reset()
	t.Cleanup(reset)
}

func settledLogger() (*slog.Logger, *bytes.Buffer) {
	var buf bytes.Buffer
	return slog.New(SettleHandler{Next: slog.NewTextHandler(&buf, nil)}), &buf
}

// After a start, an error is a warning that keeps its cause, until the grace
// ends.
func TestAnErrorIsAWarningWhileTheProcessSettles(t *testing.T) {
	resetSettle(t)
	SetGrace(time.Hour)
	log, buf := settledLogger()
	log.Error("processing failed", "error", "connection refused")
	if line := buf.String(); !strings.Contains(line, "level=WARN") || !strings.Contains(line, "settling=true") || !strings.Contains(line, "connection refused") {
		t.Fatalf("line = %q", line)
	}
	if !Settling(time.Now().Add(59*time.Minute)) || Settling(time.Now().Add(61*time.Minute)) {
		t.Fatal("the window of a start is not the grace")
	}
}

// A hold keeps the window open; its release adds the grace; a drop adds none.
func TestAHoldKeepsTheProcessSettling(t *testing.T) {
	resetSettle(t)
	SetGrace(time.Minute)
	later := time.Now().Add(2 * time.Minute)
	Hold("bus rack")
	if !Settling(later) {
		t.Fatal("a held process does not settle")
	}
	Release("bus rack")
	if !Settling(time.Now().Add(30*time.Second)) || Settling(later) {
		t.Fatal("a release does not give exactly the grace")
	}
	Hold("tcp client")
	Drop("tcp client")
	if Settling(later) {
		t.Fatal("a dropped hold still settles the process")
	}
	log, buf := settledLogger()
	settle.mu.Lock()
	settle.until = time.Time{}
	settle.mu.Unlock()
	log.Error("processing failed")
	if !strings.Contains(buf.String(), "level=ERROR") {
		t.Fatalf("an error past the grace is not an error: %q", buf.String())
	}
}

// A grace of zero turns the window off, holds included.
func TestAZeroGraceKeepsErrorsErrors(t *testing.T) {
	resetSettle(t)
	SetGrace(0)
	Hold("bus rack")
	if Settling(time.Now()) {
		t.Fatal("a zero grace settles")
	}
}

// Once the process stops, it settles for good.
func TestAStopSettlesTheProcess(t *testing.T) {
	resetSettle(t)
	SetGrace(time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	HoldWhenDone(ctx)
	cancel()
	deadline := time.Now().Add(5 * time.Second)
	for !Settling(time.Now().Add(time.Hour)) {
		if time.Now().After(deadline) {
			t.Fatal("a stopped process does not settle")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
