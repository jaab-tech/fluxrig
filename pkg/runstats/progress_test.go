// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package runstats

import (
	"runtime"
	"sync/atomic"
	"testing"
	"time"
)

func TestProgressEveryReadsTheIntervalOfAStart(t *testing.T) {
	for name, tc := range map[string]struct {
		args map[string]string
		want time.Duration
	}{
		"not asked":              {map[string]string{}, 0},
		"a nil map":              {nil, 0},
		"a second":               {map[string]string{ProgressKey: "1s"}, time.Second},
		"with spaces":            {map[string]string{ProgressKey: " 500ms "}, 500 * time.Millisecond},
		"shorter than the floor": {map[string]string{ProgressKey: "1ms"}, MinProgressEvery},
		"not a duration":         {map[string]string{ProgressKey: "often"}, 0},
		"zero":                   {map[string]string{ProgressKey: "0s"}, 0},
		"negative":               {map[string]string{ProgressKey: "-1s"}, 0},
	} {
		t.Run(name, func(t *testing.T) {
			if got := ProgressEvery(tc.args); got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

// Every calls send until stopped. stop waits for the call that is under way, so
// when it returns no call is running and none will start.
func TestEveryStopsWhenAsked(t *testing.T) {
	var calls, afterStop atomic.Int64
	var stopped atomic.Bool
	stop := Every(time.Millisecond, func() {
		calls.Add(1)
		if stopped.Load() {
			afterStop.Add(1)
		}
	})
	deadline := time.Now().Add(5 * time.Second)
	for calls.Load() < 3 {
		if time.Now().After(deadline) {
			t.Fatal("send was not called three times")
		}
		runtime.Gosched()
	}
	stop()
	stopped.Store(true)
	stop() // idempotent
	// A call that began before stop returned would have seen stopped set only
	// if it ran after; the goroutine has exited, so none can.
	if afterStop.Load() != 0 {
		t.Fatalf("send was called %d times after stop", afterStop.Load())
	}
}

func TestEveryWithNothingToDoIsHarmless(t *testing.T) {
	Every(0, func() { t.Fatal("called") })()
	Every(time.Second, nil)()
}
