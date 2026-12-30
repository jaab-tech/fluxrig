// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package config

import (
	"fmt"
	"time"
)

// Defaults of tap.store.
const (
	DefaultTapStoreStream        = "flux-tap-records"
	DefaultTapStoreMaxKeep       = "24h"
	DefaultTapStoreMaxRows       = 1000000
	DefaultTapStoreMaxBytes      = 1073741824
	DefaultTapStoreBatchInterval = "5s"
	DefaultTapStoreSweepInterval = "1m"
	DefaultTapStoreMaxPage       = 1000
)

// TapConfig holds what the Mixer does with the taps of the Racks.
type TapConfig struct {
	Store TapStoreConfig `koanf:"store"`
}

// TapStoreConfig makes the Mixer keep the records of a tap opened with a
// keep. The Rack publishes a copy of each such record to a stream, and the
// Mixer that holds the lease writes them to Parquet files on its disk, by
// Rack and gear.
type TapStoreConfig struct {
	// Enabled lets a tap ask for its records to be kept. Off, a keep is
	// refused and no stream is made.
	Enabled bool `koanf:"enabled" example:"true"`
	// Stream is the stream that captures the records to keep.
	Stream string `koanf:"stream" example:"flux-tap-records"`
	// MaxKeep is the longest keep a tap may ask for, and the age past which
	// the stream drops a record no Mixer wrote.
	MaxKeep string `koanf:"max_keep" example:"24h"`
	// KeepClear lets the records of a clear tap be kept clear. Off, they are
	// kept masked, as a read session sees them.
	KeepClear bool `koanf:"keep_clear" example:"false"`
	// MaxRows is how many records are kept for each Rack. Past it, the
	// oldest records of that Rack go first.
	MaxRows int64 `koanf:"max_rows" example:"1000000"`
	// MaxBytes bounds the stream on disk.
	MaxBytes int64 `koanf:"max_bytes" example:"1073741824"`
	// BatchInterval is how often the Mixer writes the records it read.
	BatchInterval string `koanf:"batch_interval" example:"5s"`
	// SweepInterval is how often the Mixer removes the records past their
	// keep, and the oldest records of a Rack over max_rows.
	SweepInterval string `koanf:"sweep_interval" example:"1m"`
	// MaxPage is the most records one read of the stored records returns.
	MaxPage int `koanf:"max_page" example:"1000"`
}

// KeepLimit is MaxKeep as a duration. It is valid after Validate.
func (c TapStoreConfig) KeepLimit() time.Duration {
	d, _ := time.ParseDuration(c.MaxKeep)
	return d
}

// Batch is BatchInterval as a duration. It is valid after Validate.
func (c TapStoreConfig) Batch() time.Duration {
	d, _ := time.ParseDuration(c.BatchInterval)
	return d
}

// Sweep is SweepInterval as a duration. It is valid after Validate.
func (c TapStoreConfig) Sweep() time.Duration {
	d, _ := time.ParseDuration(c.SweepInterval)
	return d
}

// Validate checks tap.store when it is on.
func (c TapStoreConfig) Validate() error {
	if !c.Enabled {
		return nil
	}
	if c.Stream == "" {
		return fmt.Errorf("tap.store.stream is required when tap.store.enabled is true")
	}
	if d, err := time.ParseDuration(c.MaxKeep); err != nil || d <= 0 {
		return fmt.Errorf("tap.store.max_keep must be a positive duration, got %q", c.MaxKeep)
	}
	if d, err := time.ParseDuration(c.BatchInterval); err != nil || d <= 0 {
		return fmt.Errorf("tap.store.batch_interval must be a positive duration, got %q", c.BatchInterval)
	}
	if d, err := time.ParseDuration(c.SweepInterval); err != nil || d <= 0 {
		return fmt.Errorf("tap.store.sweep_interval must be a positive duration, got %q", c.SweepInterval)
	}
	if c.MaxRows <= 0 {
		return fmt.Errorf("tap.store.max_rows must be positive, got %d", c.MaxRows)
	}
	if c.MaxBytes <= 0 {
		return fmt.Errorf("tap.store.max_bytes must be positive, got %d", c.MaxBytes)
	}
	if c.MaxPage <= 0 {
		return fmt.Errorf("tap.store.max_page must be positive, got %d", c.MaxPage)
	}
	return nil
}
