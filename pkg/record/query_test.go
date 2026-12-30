// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package record_test

import (
	"testing"
	"time"

	"github.com/jaab-tech/fluxrig/pkg/record"
)

func sealedChain(t *testing.T) []record.Seal {
	t.Helper()
	priv := key(t)
	base := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	// Batch 1: two management events.
	first := []record.Entry{
		{Subject: "flux.record.mixer", Seq: 1, Time: base, Data: []byte(`{"type":"management","action":"scenario.import","actor":"ops","outcome":"ok"}`)},
		{Subject: "flux.record.mixer", Seq: 2, Time: base.Add(time.Minute), Data: []byte(`{"type":"management","action":"rack.approve","actor":"ops","outcome":"ok","attrs":{"rack":"r1"}}`)},
	}
	// Batch 2: one data event from a producer.
	second := []record.Entry{
		{Subject: "flux.record.payments", Seq: 3, Time: base.Add(2 * time.Hour), Data: []byte(`{"type":"data","action":"payment.sent","actor":"rack-r1","actor_id":"9"}`)},
	}
	s1, err := record.BuildSeal(1, record.ZeroHash, first, nil, 1, 2, priv)
	if err != nil {
		t.Fatalf("build 1: %v", err)
	}
	s2, err := record.BuildSeal(2, s1.Hash, second, nil, 3, 3, priv)
	if err != nil {
		t.Fatalf("build 2: %v", err)
	}
	return []record.Seal{s1, s2}
}

func TestQueryByTimeRange(t *testing.T) {
	seals := sealedChain(t)
	base := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	got, err := record.Query(seals, record.Filter{From: base.Add(-time.Minute), To: base.Add(90 * time.Second)})
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("range query returned %d entries, want 2", len(got))
	}
	got, err = record.Query(seals, record.Filter{From: base.Add(3 * time.Hour)})
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("a range after the last entry returned %d", len(got))
	}
}

func TestQueryByAttribute(t *testing.T) {
	seals := sealedChain(t)
	got, err := record.Query(seals, record.Filter{Attrs: map[string]string{"rack": "r1"}})
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if len(got) != 1 || got[0].Seq != 2 {
		t.Fatalf("attribute filter returned %+v", got)
	}
	// An attribute only one record carries must not match records without it.
	got, err = record.Query(seals, record.Filter{Attrs: map[string]string{"rack": "r2"}})
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("an absent attribute matched %d entries", len(got))
	}
	// Nested and list values are not attributes: a payload with them matches
	// no filter on their names.
	if _, ok := record.Attributes([]byte(`{"a":{"b":1}}`))["a"]; ok {
		t.Fatal("a nested object was exposed as an attribute")
	}
}

func TestQueryRefusesAChainThatDoesNotVerify(t *testing.T) {
	seals := sealedChain(t)
	seals[0].Entries[0].Data = []byte(`{"type":"management","action":"rack.remove","actor":"attacker"}`)
	if _, err := record.Query(seals, record.Filter{}); err == nil {
		t.Fatal("query returned entries from a tampered chain")
	}
}

func TestQueryBySubjectPrefix(t *testing.T) {
	seals := sealedChain(t)
	got, err := record.Query(seals, record.Filter{SubjectPrefix: "flux.record.payments"})
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if len(got) != 1 || got[0].Seq != 3 {
		t.Fatalf("subject filter returned %+v", got)
	}
}

func TestAttrsFlagRejectsAMalformedPair(t *testing.T) {
	if _, err := record.AttrsFlag([]string{"rack"}); err == nil {
		t.Fatal("a pair without '=' was accepted")
	}
	got, err := record.AttrsFlag([]string{"url=https://x/?a=b"})
	if err != nil {
		t.Fatalf("attrs: %v", err)
	}
	if got["url"] != "https://x/?a=b" {
		t.Fatalf("value with '=' was cut: %q", got["url"])
	}
}

func TestAttrKeysListsWhatIsFilterable(t *testing.T) {
	keys := record.AttrKeys(sealedChain(t))
	want := map[string]bool{"type": true, "action": true, "actor": true, "outcome": true, "actor_id": true, "rack": true}
	if len(keys) != len(want) {
		t.Fatalf("keys = %v, want %v", keys, want)
	}
	for _, k := range keys {
		if !want[k] {
			t.Fatalf("unexpected key %q", k)
		}
	}
}
