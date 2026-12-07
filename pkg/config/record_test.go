// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package config

import (
	"strings"
	"testing"
	"time"
)

func recordBase() MixerConfig {
	cfg := MixerConfig{}
	cfg.Record = RecordConfig{
		Enabled:            true,
		EmitControlPlane:   true,
		Stream:             DefaultRecordStream,
		Subjects:           []string{"flux.record.>"},
		MaxAge:             DefaultRecordMaxAge,
		MaxBytes:           DefaultRecordMaxBytes,
		SealStream:         DefaultRecordSealStream,
		SealSubject:        DefaultRecordSealSubject,
		SealInterval:       DefaultRecordSealInterval,
		SealMaxBytes:       DefaultRecordSealMaxBytes,
		SealMaxEntries:     DefaultRecordSealMaxEntries,
		QueryMaxEntries:    10000,
		QueryMaxBytes:      64 * 1024 * 1024,
		SigningKeyFile:     "/etc/fluxrig/record.key",
		TrustedSignersFile: "/etc/fluxrig/record-trusted-signers.txt",
		Sink:               "none",
	}
	return cfg
}

func TestRecordConfigOffNeedsNothing(t *testing.T) {
	var c RecordConfig
	if err := c.Validate(StorageConfig{}, SnakeConfig{}, TelemetryConfig{}); err != nil {
		t.Fatalf("a disabled section must accept an empty config: %v", err)
	}
}

func TestRecordConfigNeedsASigningKey(t *testing.T) {
	cfg := recordBase()
	cfg.Record.SigningKeyFile = ""
	err := cfg.Record.Validate(StorageConfig{}, SnakeConfig{}, TelemetryConfig{})
	if err == nil || !strings.Contains(err.Error(), "signing_key_file") {
		t.Fatalf("want an error naming the signing key, got %v", err)
	}
}

func TestRecordConfigRefusesOneStreamForBoth(t *testing.T) {
	cfg := recordBase()
	cfg.Record.SealStream = cfg.Record.Stream
	if err := cfg.Record.Validate(StorageConfig{}, SnakeConfig{}, TelemetryConfig{}); err == nil {
		t.Fatal("the same stream for records and seals was accepted")
	}
}

func TestRecordConfigSinkStorageAcceptsEveryExistingBackend(t *testing.T) {
	cfg := recordBase()
	cfg.Record.Sink = "storage"
	cfg.Record.SinkHosts = []string{"s3.trust.example", "otel.trust.example"}
	storage := map[string]StorageConfig{
		StorageLocal: {Type: StorageLocal},
		StorageS3:    {Type: StorageS3, S3: S3StorageConfig{Endpoint: "s3.trust.example:9000"}},
		StorageNATS:  {Type: StorageNATS},
		StorageOTLP:  {Type: StorageOTLP, OTLP: OTLPStorageConfig{Endpoint: "https://otel.trust.example:4318"}},
	}
	for typ, s := range storage {
		if err := cfg.Record.Validate(s, SnakeConfig{}, TelemetryConfig{}); err != nil {
			t.Fatalf("sink=storage with %s must pass: %v", typ, err)
		}
	}
}

func TestRecordConfigRefusesARemoteSinkOutsideTheTrustPerimeter(t *testing.T) {
	cfg := recordBase()
	cfg.Record.Sink = "storage"
	cfg.Record.SinkHosts = []string{"s3.trust.example"}
	err := cfg.Record.Validate(StorageConfig{Type: StorageS3, S3: S3StorageConfig{Endpoint: "s3.public.example:443"}}, SnakeConfig{}, TelemetryConfig{})
	if err == nil || !strings.Contains(err.Error(), "s3.public.example") {
		t.Fatalf("a remote sink outside record.sink_hosts must be refused, got %v", err)
	}
	cfg.Record.SinkHosts = nil
	err = cfg.Record.Validate(StorageConfig{Type: StorageOTLP, OTLP: OTLPStorageConfig{Endpoint: "https://otel.public.example:4318"}}, SnakeConfig{}, TelemetryConfig{})
	if err == nil {
		t.Fatal("an OTLP collector with an empty record.sink_hosts must be refused")
	}
}

func TestRecordConfigRejectsOverlappingStreams(t *testing.T) {
	cfg := recordBase()
	snake := SnakeConfig{StreamSubjects: []string{"flux.msg.>", "flux.record.internal.>"}, DLQEnabled: true, DLQSubject: "flux.dlq"}
	if err := cfg.Record.Validate(StorageConfig{}, snake, TelemetryConfig{BaseSubject: "flux.telemetry"}); err == nil || !strings.Contains(err.Error(), "overlaps") {
		t.Fatalf("want a conflict with another Mixer stream, got %v", err)
	}
	cfg = recordBase()
	cfg.Record.Subjects = []string{"flux.record.>"}
	cfg.Record.SealSubject = "flux.record.seal"
	if err := cfg.Record.Validate(StorageConfig{}, SnakeConfig{}, TelemetryConfig{}); err == nil {
		t.Fatal("default seal subject was allowed to overlap the raw record prefix")
	}
}

func TestRecordConfigRefusesAnUnknownSink(t *testing.T) {
	cfg := recordBase()
	cfg.Record.Sink = "siem"
	if err := cfg.Record.Validate(StorageConfig{}, SnakeConfig{}, TelemetryConfig{}); err == nil {
		t.Fatal("an unknown sink was accepted")
	}
}

func TestRecordDefaultsAreConsistent(t *testing.T) {
	// The default raw retention must outlast many seal intervals, or a seal
	// would routinely find its records already expired.
	raw, err := parseDurationOrZero(DefaultRecordMaxAge)
	if err != nil {
		t.Fatalf("default max_age: %v", err)
	}
	interval, err := parseDurationOrZero(DefaultRecordSealInterval)
	if err != nil {
		t.Fatalf("default seal_interval: %v", err)
	}
	if raw < interval*24 {
		t.Fatalf("record.max_age %s is too close to seal_interval %s", raw, interval)
	}
}

func parseDurationOrZero(v string) (d time.Duration, err error) {
	return time.ParseDuration(v)
}

// The example an operator copies must load, with the audit trail off and its
// defaults in place. A key the struct does not declare fails the load, which is
// what keeps the example honest.
func TestMixerExampleLoadsWithTheRecordSection(t *testing.T) {
	cfg, err := LoadMixer("../../examples/configs/fluxrig-mixer.toml.example")
	if err != nil {
		t.Fatalf("the example does not load: %v", err)
	}
	if cfg.Record.Enabled {
		t.Fatal("the example turns the audit trail on")
	}
	if cfg.Record.Stream != DefaultRecordStream || cfg.Record.SealStream != DefaultRecordSealStream {
		t.Fatalf("example streams = %q, %q", cfg.Record.Stream, cfg.Record.SealStream)
	}
	if cfg.Record.SealSubject != DefaultRecordSealSubject {
		t.Fatalf("example seal subject = %q", cfg.Record.SealSubject)
	}
}

func TestRecordConfigNeedsTheControlPlaneRecordsWhenEnabled(t *testing.T) {
	cfg := recordBase()
	cfg.Record.EmitControlPlane = false
	err := cfg.Record.Validate(cfg.Observability.Storage, cfg.Snake, cfg.Telemetry)
	if err == nil || !strings.Contains(err.Error(), "emit_control_plane") {
		t.Fatalf("an enabled trail with the control-plane records off must be refused, got %v", err)
	}
}
