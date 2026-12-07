// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package record_test

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/jaab-tech/fluxrig/pkg/record"
)

// threeSeals builds a chain of three one-record seals, signed by one issuer.
func threeSeals(t *testing.T) ([]record.Seal, string) {
	t.Helper()
	priv := key(t)
	id, err := record.SigningKeyID(priv)
	if err != nil {
		t.Fatalf("signer id: %v", err)
	}
	base := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	entry := func(seq uint64) []record.Entry {
		return []record.Entry{{Subject: "flux.record.mixer", Seq: seq, Time: base.Add(time.Duration(seq) * time.Second), Data: []byte(`{"type":"test"}`)}}
	}
	var seals []record.Seal
	prev := record.ZeroHash
	for i := uint64(1); i <= 3; i++ {
		seal, err := record.BuildSeal(i, prev, entry(i), nil, i, i, priv)
		if err != nil {
			t.Fatalf("seal %d: %v", i, err)
		}
		seals = append(seals, seal)
		prev = seal.Hash
	}
	return seals, id
}

func TestCheckSinkHeadPassesWhenTheTrailHoldsTheSinkHead(t *testing.T) {
	seals, id := threeSeals(t)
	local := map[uint64]string{1: seals[0].Hash, 2: seals[1].Hash}
	if err := record.CheckSinkHead(local, 2, seals[1], []string{id}); err != nil {
		t.Fatalf("a matching head must pass: %v", err)
	}
	// The sink copy is one seal behind the trail: a normal lag, not a cut.
	if err := record.CheckSinkHead(map[uint64]string{1: seals[0].Hash}, 1, seals[0], []string{id}); err != nil {
		t.Fatalf("a head one behind the trail must pass: %v", err)
	}
}

func TestCheckSinkHeadRefusesACutTail(t *testing.T) {
	seals, id := threeSeals(t)
	local := map[uint64]string{1: seals[0].Hash, 2: seals[1].Hash}
	err := record.CheckSinkHead(local, 2, seals[2], []string{id})
	if !errors.Is(err, record.ErrSinkAhead) {
		t.Fatalf("the sink holds seal 3 and the trail ends at 2: got %v", err)
	}
}

func TestCheckSinkHeadRefusesADivergedSeal(t *testing.T) {
	seals, id := threeSeals(t)
	local := map[uint64]string{1: seals[0].Hash, 2: "rewritten"}
	err := record.CheckSinkHead(local, 2, seals[1], []string{id})
	if !errors.Is(err, record.ErrSinkDiverged) {
		t.Fatalf("a seal with another hash must diverge: got %v", err)
	}
}

func TestCheckSinkHeadRefusesAnUntrustedIssuer(t *testing.T) {
	seals, _ := threeSeals(t)
	local := map[uint64]string{1: seals[0].Hash, 2: seals[1].Hash}
	if err := record.CheckSinkHead(local, 2, seals[1], []string{"not-the-issuer"}); err == nil {
		t.Fatal("a head from an untrusted issuer must be refused")
	}
}

func TestSinkReaderHeadIsTheNewestKey(t *testing.T) {
	seals, _ := threeSeals(t)
	objects := map[string][]byte{}
	for _, s := range seals {
		data, err := s.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		objects[record.SealObjectKey("", s)] = data
	}
	reader := record.SinkReader{
		Keys: func(_ context.Context, prefix string) ([]string, error) {
			var keys []string
			for k := range objects {
				keys = append(keys, k)
			}
			return keys, nil
		},
		Fetch: func(_ context.Context, key, path string) error {
			return os.WriteFile(path, objects[key], 0o600)
		},
	}
	head, found, err := reader.Head(context.Background())
	if err != nil || !found {
		t.Fatalf("head found=%v err=%v", found, err)
	}
	if head.Index != 3 {
		t.Fatalf("head index = %d, want the newest seal 3", head.Index)
	}
}
