// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package duckdb

import (
	"context"
	"log/slog"
	"testing"
	"time"
)

func TestAuditSealSinkIsIdempotentAndCheckpointIsMonotonic(t *testing.T) {
	ctx := context.Background()
	s, err := NewStore(slog.Default(), "")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if migrateErr := s.Migrate(ctx); migrateErr != nil {
		t.Fatal(migrateErr)
	}
	data := []byte(`{"seal":1}`)
	at := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	if putErr := s.PutRecordSeal(ctx, 1, 1, 2, "hash1", at, data); putErr != nil {
		t.Fatal(putErr)
	}
	if replayErr := s.PutRecordSeal(ctx, 1, 1, 2, "hash1", at, data); replayErr != nil {
		t.Fatalf("replaying same seal must be idempotent: %v", replayErr)
	}
	if conflictingErr := s.PutRecordSeal(ctx, 1, 1, 2, "different", at, data); conflictingErr == nil {
		t.Fatal("a different seal reused an existing index")
	}

	index, last, hash, found, err := s.LoadRecordSinkCheckpoint(ctx, "sink-a")
	if err != nil || found {
		t.Fatalf("empty checkpoint = %d %d %q %t %v", index, last, hash, found, err)
	}
	if saveErr := s.SaveRecordSinkCheckpoint(ctx, "sink-a", 1, 2, "hash1"); saveErr != nil {
		t.Fatal(saveErr)
	}
	index, last, hash, found, err = s.LoadRecordSinkCheckpoint(ctx, "sink-a")
	if err != nil || !found || index != 1 || last != 2 || hash != "hash1" {
		t.Fatalf("saved checkpoint = %d %d %q %t %v", index, last, hash, found, err)
	}
	if err := s.SaveRecordSinkCheckpoint(ctx, "sink-a", 1, 2, "other"); err == nil {
		t.Fatal("a checkpoint overwrote the hash at its current index")
	}
	if err := s.SaveRecordSinkCheckpoint(ctx, "sink-a", 0, 0, ""); err == nil {
		t.Fatal("a checkpoint moved backwards")
	}
}
