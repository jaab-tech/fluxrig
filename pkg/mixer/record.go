// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package mixer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"go.opentelemetry.io/otel/metric"

	"github.com/jaab-tech/fluxrig/pkg/bus"
	"github.com/jaab-tech/fluxrig/pkg/config"
	"github.com/jaab-tech/fluxrig/pkg/mixer/api"
	"github.com/jaab-tech/fluxrig/pkg/record"
	"github.com/jaab-tech/fluxrig/pkg/registry/kvstore"
	"github.com/jaab-tech/fluxrig/pkg/store/duckdb"
)

type recordEnrollmentSetter interface {
	SetAuditRecorder(func(context.Context, record.Event) error)
}

// setupRecordTrail starts the sealer and wires record emission into the API
// and enrollment controller. It runs after the Mixer has its bus connection.
func (a *App) setupRecordTrail(ctx context.Context, b *bus.NatsBus, store *duckdb.Store, lease *kvstore.Lease, enrollment recordEnrollmentSetter) error {
	if err := a.startRecordSealer(ctx, b, store, lease); err != nil {
		return err
	}
	a.initRecordEmitter(b)
	if a.recordEmitter != nil && enrollment != nil {
		enrollment.SetAuditRecorder(a.recordEmitter.Emit)
	}
	return nil
}

// registerRecordMetrics adds the audit counters to the Mixer meter when the
// trail is on. The normal telemetry switch decides whether the meter exports.
func (a *App) registerRecordMetrics(meter metric.Meter) {
	if !a.cfg.Record.Enabled || a.recordMetrics == nil {
		return
	}
	if err := a.recordMetrics.Register(meter); err != nil {
		a.log.Error("failed to register audit trail metrics", "error", err)
	}
}

// startRecordTrail starts the audit trail: the sealer that appends sealed
// batches while this Mixer holds the write lease, and the reader the API uses
// to answer queries and verification.
//
// Every Mixer builds the reader, because a read must work on any Mixer. Only
// the holder writes, and the sealer checks the lease before each batch: two
// chains would make every seal after the split unverifiable.
func (a *App) startRecordSealer(ctx context.Context, b *bus.NatsBus, store *duckdb.Store, lease *kvstore.Lease) error {
	if !a.cfg.Record.Enabled {
		return nil
	}
	if b == nil || b.JetStream() == nil {
		return fmt.Errorf("record is enabled but the bus is not connected")
	}
	rc := a.cfg.Record
	trail := record.NewStore(b.JetStream(), rc.Stream, rc.SealStream, rc.SealSubject)

	priv, err := record.LoadSigningKey(rc.SigningKeyFile)
	if err != nil {
		return fmt.Errorf("record: load signing key %q: %w", rc.SigningKeyFile, err)
	}
	trusted, err := record.LoadTrustedSigners(rc.TrustedSignersFile)
	if err != nil {
		return fmt.Errorf("record: load trusted signers %q: %w", rc.TrustedSignersFile, err)
	}
	_, err = record.RequireTrustedSigner(priv, trusted)
	if err != nil {
		return fmt.Errorf("record: add the active public key to record.trusted_signers_file before starting the Mixer: %w", err)
	}
	a.recordTrusted = trusted
	warnWorldReadable(a.log, rc.SigningKeyFile)

	interval, _ := time.ParseDuration(rc.SealInterval)
	sealer := &record.Sealer{
		Store:           trail,
		Signer:          priv,
		Interval:        interval,
		MaxBatchBytes:   rc.SealMaxBytes,
		MaxBatchEntries: rc.SealMaxEntries,
		Log:             a.log,
		Metrics:         a.recordMetrics,
		TrustedSigners:  trusted,
	}
	if lease != nil {
		sealer.Held = lease.Held
	} else {
		// With the lease off, config validation permits only one Mixer.
		sealer.Held = func() bool { return true }
	}
	sink, sinkID, err := a.recordSink(ctx, b, store)
	if err != nil {
		return fmt.Errorf("record: configure the external sink: %w", err)
	}
	sealer.Sink = sink
	sealer.Checkpoint = store
	sealer.SinkID = sinkID
	if a.recordRemote != nil {
		// An object store copy is read back before the first seal, so a Mixer
		// that lost its trail does not start a second chain over the first.
		sealer.SinkHead = a.recordSinkReader().Head
	}
	go sealer.Run(ctx)
	a.log.Info("audit trail sealer started", "stream", rc.Stream, "seals", rc.SealStream,
		"interval", interval.String(), "lease_enabled", lease != nil,
		"trusted_signers", len(trusted))
	return nil
}

// wireRecordAPI gives the API the writer of control-plane events and the reader
// of the chain. Called after both the trail and the server exist.
func (a *App) wireRecordAPI(b *bus.NatsBus, srv *api.Server) {
	if !a.cfg.Record.Enabled || b == nil {
		return
	}
	rc := a.cfg.Record
	trail := record.NewStore(b.JetStream(), rc.Stream, rc.SealStream, rc.SealSubject)
	a.initRecordEmitter(b)
	srv.SetRecordWiring(a.recordEmitter, trail, a.recordTrusted, a.recordMetrics)
	if a.cfg.Record.Sink == "storage" {
		srv.SetRecordSink(a.recordSinkReader())
	}
}

// recordSinkReader reads the object copy of the trail for verification. The
// remote is looked up on each call: the sealer that opens it may start after the
// API is wired, and an unset remote answers with an error, not a silent pass.
func (a *App) recordSinkReader() *record.SinkReader {
	return &record.SinkReader{
		Prefix: a.cfg.Record.SinkPrefix,
		Keys: func(ctx context.Context, prefix string) ([]string, error) {
			if a.recordRemote == nil {
				return nil, fmt.Errorf("the sink is not open yet")
			}
			objs, err := a.recordRemote.List(ctx, prefix)
			if err != nil {
				return nil, err
			}
			keys := make([]string, 0, len(objs))
			for _, o := range objs {
				keys = append(keys, o.Key)
			}
			return keys, nil
		},
		Fetch: func(ctx context.Context, key, path string) error {
			if a.recordRemote == nil {
				return fmt.Errorf("the sink is not open yet")
			}
			return a.recordRemote.Get(ctx, key, path)
		},
	}
}

// initRecordEmitter binds the Mixer's records to the raw stream. Producers
// write to this same subject range, but only the Mixer creates the seal stream.
func (a *App) initRecordEmitter(b *bus.NatsBus) {
	if !a.cfg.Record.Enabled || !a.cfg.Record.EmitControlPlane || b == nil {
		return
	}
	a.recordEmitter = &record.Emitter{
		Pub:     b,
		Subject: eventRecordSubject(a.cfg.Record.Subjects),
		Metrics: a.recordMetrics,
	}
}

// eventRecordSubject names the subject the Mixer writes its own events to. The
// first configured subject with a trailing ".>" gives the prefix; without one
// the trail would have nowhere to write, so the sealer subject is split.
func eventRecordSubject(subjects []string) string {
	for _, s := range subjects {
		if len(s) > 2 && s[len(s)-2:] == ".>" {
			return s[:len(s)-2] + ".mixer"
		}
	}
	return subjects[0]
}

// recordSink builds the object store a copy of each seal goes to. "storage"
// reuses the telemetry bucket, so an operator configures one bucket and both
// the telemetry and the trail land in it under different prefixes.
func (a *App) recordSink(ctx context.Context, b *bus.NatsBus, store *duckdb.Store) (record.Sink, string, error) {
	switch a.cfg.Record.Sink {
	case "", "none":
		return nil, "", nil
	case "storage":
		sc := a.cfg.Observability.Storage
		var sink record.Sink
		switch sc.Type {
		case config.StorageLocal:
			sink = record.LocalSink{Store: store}
		case config.StorageS3, config.StorageNATS:
			remote, err := storageRemoteFor(ctx, &sc, b, a.cfg.Snake.Replicas, a.log)
			if err != nil {
				return nil, "", err
			}
			a.recordRemote = remote
			sink = record.RemoteSink{Remote: remote, Prefix: a.cfg.Record.SinkPrefix}
		case config.StorageOTLP:
			timeout, err := time.ParseDuration(sc.CommitTimeout)
			if err != nil || timeout <= 0 {
				timeout = 30 * time.Second
			}
			sink, err = record.NewOTLPSink(sc.OTLP.Endpoint, sc.OTLP.CAFile, sc.OTLP.HeadersFile, timeout)
			if err != nil {
				return nil, "", err
			}
		default:
			return nil, "", fmt.Errorf("record.sink=storage does not support storage type %q", sc.Type)
		}
		return sink, a.recordSinkID(sc), nil
	default:
		return nil, "", fmt.Errorf("unsupported record.sink %q", a.cfg.Record.Sink)
	}
}

// recordSinkID makes a local checkpoint specific to the configured destination
// without writing credentials into DuckDB.
func (a *App) recordSinkID(sc config.StorageConfig) string {
	parts := []string{sc.Type, a.cfg.Record.SinkPrefix}
	switch sc.Type {
	case config.StorageLocal:
		parts = append(parts, a.cfg.Store.Dir)
	case config.StorageS3:
		parts = append(parts, sc.S3.Endpoint, sc.S3.Bucket, sc.S3.Prefix, sc.S3.Region)
	case config.StorageNATS:
		parts = append(parts, sc.NATS.Bucket, a.cfg.Snake.ClusterName)
	case config.StorageOTLP:
		parts = append(parts, sc.OTLP.Endpoint)
	}
	sum := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return hex.EncodeToString(sum[:])
}
