// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package duckdb

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"

	"github.com/jaab-tech/fluxrig/pkg/lockfile"
)

// Migration defines a single database state transition.
type Migration struct {
	Version int
	Name    string
	Up      func(context.Context, *sql.Tx) error
}

// migrations list - APPEND ONLY.
// We use integer versions matching the slice index + 1 for simplicity,
// or explicit version checks.
// PRAGMA user_version starts at 0.
var migrations = []Migration{
	{
		Version: 1,
		Name:    "init_fluxrig_schema",
		Up:      migrateV1,
	},
	{
		Version: 2,
		Name:    "registry_moved_to_kv",
		Up:      migrateV2,
	},
	{
		Version: 3,
		Name:    "registry_many_entities_per_machine",
		Up:      migrateV3,
	},
	{
		Version: 4,
		Name:    "mixer_audit_seals",
		Up:      migrateV4,
	},
	{
		Version: 5,
		Name:    "record_sink_checkpoints",
		Up:      migrateV5,
	},
}

// migrateV4 adds the local copy of sealed audit batches. The canonical chain is
// in JetStream. This table is the local sink when record.sink uses local storage.
func migrateV4(ctx context.Context, tx *sql.Tx) error {
	_, err := tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS audit_seals (
		seal_index BIGINT PRIMARY KEY,
		first_seq BIGINT NOT NULL,
		last_seq BIGINT NOT NULL,
		seal_hash VARCHAR NOT NULL,
		sealed_at TIMESTAMP NOT NULL,
		payload BLOB NOT NULL
	)`)
	if err != nil {
		return fmt.Errorf("create audit_seals: %w", err)
	}
	return nil
}

// migrateV5 adds the per-Mixer checkpoint for copying audit seals to the
// configured external sink. The seal stream remains canonical. This table
// prevents a normal restart from uploading every old seal again.
func migrateV5(ctx context.Context, tx *sql.Tx) error {
	_, err := tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS record_sink_checkpoints (
		sink_id VARCHAR PRIMARY KEY,
		seal_index BIGINT NOT NULL,
		last_seq BIGINT NOT NULL,
		seal_hash VARCHAR NOT NULL,
		updated_at TIMESTAMP NOT NULL
	)`)
	if err != nil {
		return fmt.Errorf("create record_sink_checkpoints: %w", err)
	}
	return nil
}

// migrateV2 deletes the Mixer, Rack and Snake rows. The registry of those
// entities, secrets included, lives in the JetStream key-value registry from
// this version on; a row left here would keep a plaintext secret on disk
// that nothing reads. The table stays for the local topology rows.
func migrateV2(ctx context.Context, tx *sql.Tx) error {
	if _, err := tx.ExecContext(ctx, "DELETE FROM registry WHERE type_id IN (2, 4, 9)"); err != nil {
		return fmt.Errorf("drop registry identity rows: %w", err)
	}
	return nil
}

// migrateV3 drops the unique index on (machine_id, type_id). It allowed one row
// of each type per machine, which fitted the identity rows of version 1 (one
// Rack per machine). Those rows live in the key-value registry now, and what the
// table holds is the topology of a scenario: many gears, ports and wires on one
// machine. With the index, only the first of each kind was stored and every
// other registration failed. A plain index keeps the lookup by machine and type.
func migrateV3(ctx context.Context, tx *sql.Tx) error {
	if _, err := tx.ExecContext(ctx, "DROP INDEX IF EXISTS idx_registry_machine"); err != nil {
		return fmt.Errorf("drop unique registry machine index: %w", err)
	}
	if _, err := tx.ExecContext(ctx, "CREATE INDEX IF NOT EXISTS idx_registry_machine_type ON registry (machine_id, type_id)"); err != nil {
		return fmt.Errorf("create registry machine index: %w", err)
	}
	return nil
}

// Migrate runs pending migrations.
//
// The version-check-then-apply sequence below is not atomic on its own: two
// callers racing it can both read the same currentVersion and both attempt
// migrateV1, which seeds fixed-PK rows a second insert conflicts on. A Mutex
// closes that within one process; a store opened by two Mixer processes
// against the same data directory is not stopped by a Mutex, since each
// process has its own, so a flock-based advisory lock on a file beside the
// store closes it across processes too. An in-memory store cannot be shared
// across processes in the first place, so it skips the file lock.
func (s *Store) Migrate(ctx context.Context) error {
	s.migrateMu.Lock()
	defer s.migrateMu.Unlock()

	if !s.isMemory {
		lock, err := lockfile.Acquire(filepath.Join(s.dataDir, ".migrate.lock"))
		if err != nil {
			return fmt.Errorf("failed to acquire migration lock (is another Mixer process running against %s?): %w", s.dataDir, err)
		}
		defer func() {
			if errRel := lock.Release(); errRel != nil {
				s.log.Error("failed to release migration lock", "error", errRel)
			}
		}()
	}

	s.log.Info("checking database migrations")

	// 0. Ensure Version Table Exists
	if _, err := s.db.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS _schema_version (version INTEGER)"); err != nil {
		return fmt.Errorf("failed to create version table: %w", err)
	}

	// 1. Get Current Version
	var currentVersion int
	row := s.db.QueryRowContext(ctx, "SELECT version FROM _schema_version LIMIT 1")
	if err := row.Scan(&currentVersion); err != nil {
		if err == sql.ErrNoRows {
			currentVersion = 0
			// Initialize
			if _, errExec := s.db.ExecContext(ctx, "INSERT INTO _schema_version VALUES (0)"); errExec != nil {
				return errExec
			}
		} else {
			return fmt.Errorf("failed to query schema version: %w", err)
		}
	}

	if currentVersion >= len(migrations) {
		s.log.Info("database is up to date", "version", currentVersion)
		return nil
	}

	// 2. Run Pending Migrations
	for _, m := range migrations {
		if m.Version <= currentVersion {
			continue
		}

		s.log.Info("applying migration", "version", m.Version, "name", m.Name)

		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return fmt.Errorf("failed to begin tx for migration %d: %w", m.Version, err)
		}

		if err := m.Up(ctx, tx); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("migration %d (%s) failed: %w", m.Version, m.Name, err)
		}

		// Update Version
		if _, err := tx.ExecContext(ctx, "UPDATE _schema_version SET version = ?", m.Version); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("failed to update version to %d: %w", m.Version, err)
		}

		if err := tx.Commit(); err != nil {
			return fmt.Errorf("failed to commit migration %d: %w", m.Version, err)
		}
	}

	return nil
}

// --- Migration Steps ---

// V1: Initial fluxrig Schema (128-bit UUID Native)
func migrateV1(ctx context.Context, tx *sql.Tx) error {
	query := `
	-- Registry & Entity Types
	CREATE TABLE IF NOT EXISTS registry (
		entity_id UUID PRIMARY KEY,
		type_id USMALLINT,
		machine_id UUID,
		mixer_id UUID,
		name TEXT,
		status TEXT DEFAULT 'offline',
		version TEXT,
		ip TEXT,
		port INTEGER,
		secret TEXT,
		first_seen TIMESTAMP,
		last_seen TIMESTAMP,
		update_count INTEGER DEFAULT 0,
		stats TEXT,
		config TEXT,
		attributes TEXT
	);
	CREATE UNIQUE INDEX IF NOT EXISTS idx_registry_name ON registry (name);
	CREATE UNIQUE INDEX IF NOT EXISTS idx_registry_machine ON registry (machine_id, type_id);
	
	CREATE TABLE IF NOT EXISTS entity_types (
		id USMALLINT PRIMARY KEY,
		name TEXT
	);

	-- Telemetry Tables
	CREATE TABLE IF NOT EXISTS telemetry_logs (
		timestamp TIMESTAMP,
		entity_id UUID,
		entity_type TEXT,
		entity_name TEXT,
		trace_id TEXT,
		span_id TEXT,
		severity TEXT,
		source_file TEXT,
		source_line INTEGER,
		source_func TEXT,
		body TEXT,
		attributes TEXT
	);

	CREATE TABLE IF NOT EXISTS telemetry_spans (
		start_time TIMESTAMP,
		end_time TIMESTAMP,
		entity_id UUID,
		entity_name TEXT,
		trace_id TEXT,
		span_id TEXT,
		parent_span_id TEXT,
		name TEXT,
		kind TEXT,
		status_code TEXT,
		status_message TEXT,
		attributes TEXT
	);

	CREATE TABLE IF NOT EXISTS telemetry_metrics (
		timestamp TIMESTAMP,
		entity_id UUID,
		entity_name TEXT,
		name TEXT,
		description TEXT,
		type TEXT,
		value DOUBLE,
		unit TEXT,
		attributes TEXT
	);

	-- Archiver Buffer
	CREATE TABLE IF NOT EXISTS archiver_buffer (
		ts TIMESTAMP,
		flux_id UUID,
		trace_id TEXT,
		wire_id UUID,
		subject TEXT,
		payload BLOB,
		meta TEXT
	);

	-- Populate Entity Types
	INSERT INTO entity_types (id, name) VALUES 
		(0, 'RESERVED'), (1, 'CLUSTER'), (2, 'MIXER'), (3, 'MSG'), (4, 'RACK'), 
		(5, 'GEAR'), (6, 'PORT_IN'), (7, 'PORT_OUT'), (8, 'WIRE'), (9, 'SNAKE'),
		(10, 'SCENARIO'), (11, 'SESSION'), (12, 'SPEC');
	`
	if _, err := tx.ExecContext(ctx, query); err != nil {
		return err
	}

	return nil
}
