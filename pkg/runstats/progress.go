// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package runstats

import (
	"strings"
	"sync"
	"time"
)

// ProgressEvery reads the interval of interim reports from the arguments of a
// sim.start. It answers zero when none was asked for, or when the value is not
// a duration; a value below MinProgressEvery counts as MinProgressEvery.
func ProgressEvery(args map[string]string) time.Duration {
	v := strings.TrimSpace(args[ProgressKey])
	if v == "" {
		return 0
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		return 0
	}
	return max(d, MinProgressEvery)
}

// Every calls send once each interval until the function it returns is called.
// After that returns, send is not called again. A gear starts it when a run
// that asked for progress begins, and stops it when the run ends.
func Every(interval time.Duration, send func()) (stop func()) {
	if interval <= 0 || send == nil {
		return func() {}
	}
	quit := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-quit:
				return
			case <-t.C:
				send()
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			close(quit)
			<-done
		})
	}
}
