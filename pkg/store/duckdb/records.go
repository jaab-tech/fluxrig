// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package duckdb

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// PutRecordSeal stores a local copy of one sealed audit batch. Repeating the
// same seal is idempotent. Reusing an index for another hash is an error: it
// must not silently overwrite evidence.
func (s *Store) PutRecordSeal(ctx context.Context, index, firstSeq, lastSeq uint64, hash string, sealedAt time.Time, payload []byte) error {
	if s.db == nil {
		return fmt.Errorf("duckdb: record sink has no database")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("duckdb: begin audit seal transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var existing string
	err = tx.QueryRowContext(ctx, "SELECT seal_hash FROM audit_seals WHERE seal_index = ?", index).Scan(&existing)
	switch {
	case err == nil:
		if existing != hash {
			return fmt.Errorf("duckdb: audit seal index %d already has hash %s, not %s", index, existing, hash)
		}
		// Same seal replayed. Keep the first stored payload as the local copy.
		return tx.Commit()
	case errors.Is(err, sql.ErrNoRows):
	default:
		return fmt.Errorf("duckdb: read local audit seal %d: %w", index, err)
	}

	if _, err := tx.ExecContext(ctx, `INSERT INTO audit_seals
		(seal_index, first_seq, last_seq, seal_hash, sealed_at, payload)
		VALUES (?, ?, ?, ?, ?, ?)`, index, firstSeq, lastSeq, hash, sealedAt.UTC(), payload); err != nil {
		return fmt.Errorf("duckdb: insert local audit seal %d: %w", index, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("duckdb: commit local audit seal %d: %w", index, err)
	}
	return nil
}

// LoadRecordSinkCheckpoint returns the last seal copied by this Mixer to one
// sink. found is false when this sink has not received any seals yet.
func (s *Store) LoadRecordSinkCheckpoint(ctx context.Context, sinkID string) (index, lastSeq uint64, hash string, found bool, err error) {
	if s.db == nil {
		return 0, 0, "", false, fmt.Errorf("duckdb: record sink has no database")
	}
	err = s.db.QueryRowContext(ctx, `SELECT seal_index, last_seq, seal_hash
		FROM record_sink_checkpoints WHERE sink_id = ?`, sinkID).Scan(&index, &lastSeq, &hash)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, 0, "", false, nil
	}
	if err != nil {
		return 0, 0, "", false, fmt.Errorf("duckdb: read record sink checkpoint: %w", err)
	}
	return index, lastSeq, hash, true, nil
}

// SaveRecordSinkCheckpoint advances a sink checkpoint. It refuses to move
// backwards or to assign two hashes to one chain index.
func (s *Store) SaveRecordSinkCheckpoint(ctx context.Context, sinkID string, index, lastSeq uint64, hash string) error {
	if s.db == nil {
		return fmt.Errorf("duckdb: record sink has no database")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("duckdb: begin record sink checkpoint: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	var oldIndex uint64
	var oldHash string
	err = tx.QueryRowContext(ctx, `SELECT seal_index, seal_hash FROM record_sink_checkpoints WHERE sink_id = ?`, sinkID).Scan(&oldIndex, &oldHash)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		_, err = tx.ExecContext(ctx, `INSERT INTO record_sink_checkpoints (sink_id, seal_index, last_seq, seal_hash, updated_at) VALUES (?, ?, ?, ?, ?)`,
			sinkID, index, lastSeq, hash, time.Now().UTC())
	case err != nil:
		return fmt.Errorf("duckdb: read record sink checkpoint: %w", err)
	case index < oldIndex:
		return fmt.Errorf("duckdb: record sink checkpoint would move backwards from %d to %d", oldIndex, index)
	case index == oldIndex && hash != oldHash:
		return fmt.Errorf("duckdb: record sink checkpoint index %d already has a different hash", index)
	case index == oldIndex:
		return tx.Commit()
	default:
		_, err = tx.ExecContext(ctx, `UPDATE record_sink_checkpoints
			SET seal_index = ?, last_seq = ?, seal_hash = ?, updated_at = ? WHERE sink_id = ?`,
			index, lastSeq, hash, time.Now().UTC(), sinkID)
	}
	if err != nil {
		return fmt.Errorf("duckdb: save record sink checkpoint: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("duckdb: commit record sink checkpoint: %w", err)
	}
	return nil
}
