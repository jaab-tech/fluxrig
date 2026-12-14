// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package shipper

import (
	"strings"
	"testing"

	tidwal "github.com/tidwall/wal"

	"github.com/jaab-tech/fluxrig/pkg/telemetry/wal"
)

// During an outage nothing is shipped, so nothing is truncated as shipped.
// The cap must still hold: the oldest lines go, the newest stay, and the
// cursor moves past what went so the next read does not find a hole.
func TestShipper_TheCapHoldsWhileNothingIsShipped(t *testing.T) {
	dir := t.TempDir()
	w, err := wal.Open(dir+"/wal", &tidwal.Options{SegmentSize: 64 * 1024})
	if err != nil {
		t.Fatalf("open WAL: %v", err)
	}
	defer func() { _ = w.Close() }()
	cursor, err := NewCursor(dir + "/cursor.json")
	if err != nil {
		t.Fatalf("cursor: %v", err)
	}

	const maxMB = 1
	line := strings.Repeat("x", 4096)
	for walSize(t, w) < 2*maxMB*1024*1024 {
		if err = w.Write(line); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	lastBefore, _ := w.LastIndex()

	s := NewLogShipper(&mockBus{}, w, cursor, "flux.telemetry", maxMB, 0, 0)
	index := s.enforceCap(0)

	if got := walSize(t, w); got > maxMB*1024*1024 {
		t.Fatalf("WAL is %d bytes after the cap, want at most %d", got, maxMB*1024*1024)
	}
	first, _ := w.FirstIndex()
	last, _ := w.LastIndex()
	if last != lastBefore {
		t.Fatalf("last index %d, want %d: the newest lines must stay", last, lastBefore)
	}
	if first <= 1 {
		t.Fatalf("first index %d: the oldest lines should have gone", first)
	}
	if index != first-1 || cursor.Get() != first-1 {
		t.Fatalf("index %d, cursor %d, want both %d: the next read must be the first line kept", index, cursor.Get(), first-1)
	}
	if _, err = w.Read(index + 1); err != nil {
		t.Fatalf("read after the cap: %v", err)
	}
}

// A WAL under its cap keeps everything, and a cap of 0 is no cap.
func TestShipper_UnderTheCapNothingIsDropped(t *testing.T) {
	dir := t.TempDir()
	w, err := wal.Open(dir+"/wal", nil)
	if err != nil {
		t.Fatalf("open WAL: %v", err)
	}
	defer func() { _ = w.Close() }()
	cursor, _ := NewCursor(dir + "/cursor.json")
	for i := 0; i < 100; i++ {
		_ = w.Write("line")
	}
	for _, maxMB := range []int{0, 500} {
		s := NewLogShipper(&mockBus{}, w, cursor, "flux.telemetry", maxMB, 0, 0)
		if index := s.enforceCap(7); index != 7 {
			t.Fatalf("cap %d MB moved the index to %d", maxMB, index)
		}
		if first, _ := w.FirstIndex(); first != 1 {
			t.Fatalf("cap %d MB dropped lines: first index %d", maxMB, first)
		}
	}
}

func walSize(t *testing.T, w *wal.WAL) int64 {
	t.Helper()
	n, err := w.Size()
	if err != nil {
		t.Fatalf("WAL size: %v", err)
	}
	return n
}
