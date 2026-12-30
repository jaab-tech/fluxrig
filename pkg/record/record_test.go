// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package record_test

import (
	"crypto/ed25519"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/jaab-tech/fluxrig/pkg/record"
)

func key(t *testing.T) ed25519.PrivateKey {
	t.Helper()
	_, priv, err := record.NewSigningKey()
	if err != nil {
		t.Fatalf("key: %v", err)
	}
	return priv
}

func entries(n int, startSeq uint64) []record.Entry {
	out := make([]record.Entry, 0, n)
	base := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	for i := 0; i < n; i++ {
		out = append(out, record.Entry{
			Subject: "flux.record.mixer",
			Seq:     startSeq + uint64(i),
			Time:    base.Add(time.Duration(i) * time.Second),
			Data:    []byte(`{"type":"management","action":"scenario.import","actor":"ops"}`),
		})
	}
	return out
}

func TestSealChainsAndVerifies(t *testing.T) {
	priv := key(t)
	first, err := record.BuildSeal(1, record.ZeroHash, entries(3, 1), nil, 1, 3, priv)
	if err != nil {
		t.Fatalf("build 1: %v", err)
	}
	second, err := record.BuildSeal(2, first.Hash, entries(2, 4), nil, 4, 5, priv)
	if err != nil {
		t.Fatalf("build 2: %v", err)
	}
	if first.Hash == second.Hash {
		t.Fatal("two seals share a hash")
	}
	if second.PrevHash != first.Hash {
		t.Fatalf("second seal does not chain: %s", second.PrevHash)
	}
	if err := record.VerifyChain([]record.Seal{first, second}); err != nil {
		t.Fatalf("verify: %v", err)
	}
}

func TestVerifyDetectsAnAlteredEntry(t *testing.T) {
	priv := key(t)
	seal, err := record.BuildSeal(1, record.ZeroHash, entries(3, 1), nil, 1, 3, priv)
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	seal.Entries[1].Data = []byte(`{"type":"management","action":"rack.remove","actor":"attacker"}`)
	err = record.VerifyChain([]record.Seal{seal})
	if err == nil {
		t.Fatal("an altered entry verified")
	}
}

func TestVerifyDetectsAnAlteredHeader(t *testing.T) {
	priv := key(t)
	seal, err := record.BuildSeal(1, record.ZeroHash, entries(2, 1), nil, 1, 2, priv)
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	seal.FirstSeq = 99
	if err := record.VerifyChain([]record.Seal{seal}); err == nil {
		t.Fatal("an altered header verified")
	}
}

func TestVerifyDetectsABrokenChain(t *testing.T) {
	priv := key(t)
	first, _ := record.BuildSeal(1, record.ZeroHash, entries(1, 1), nil, 1, 1, priv)
	second, _ := record.BuildSeal(2, first.Hash, entries(1, 2), nil, 2, 2, priv)
	// Drop the first seal: the second one now starts a chain at index 2.
	err := record.VerifyChain([]record.Seal{second})
	if err == nil {
		t.Fatal("a chain with a missing seal verified")
	}
}

func TestVerifyDetectsAForeignSignature(t *testing.T) {
	priv := key(t)
	other := key(t)
	seal, err := record.BuildSeal(1, record.ZeroHash, entries(2, 1), nil, 1, 2, priv)
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	// Flip one bit of the signature. Replacing the tail would be flaky: a
	// signature that already ends in the replacement byte would not change.
	sig, err := hex.DecodeString(seal.Signature)
	if err != nil {
		t.Fatalf("decode signature: %v", err)
	}
	sig[0] ^= 0x01
	seal.Signature = hex.EncodeToString(sig)
	if err := record.VerifyChain([]record.Seal{seal}); err == nil {
		t.Fatal("a tampered signature verified")
	}
	// A seal signed by someone else does not verify under this signer either.
	foreign, _ := record.BuildSeal(1, record.ZeroHash, entries(2, 1), nil, 1, 2, other)
	foreign.Signer = seal.Signer
	if err := record.VerifyChain([]record.Seal{foreign}); err == nil {
		t.Fatal("a seal with another signer's key verified")
	}
}

func TestBuildSealRefusesAnEmptyBatch(t *testing.T) {
	if _, err := record.BuildSeal(1, record.ZeroHash, nil, nil, 1, 1, key(t)); err == nil {
		t.Fatal("an empty batch was sealed")
	}
}

func TestSealRoundTripsThroughJSON(t *testing.T) {
	seal, err := record.BuildSeal(7, record.ZeroHash, entries(2, 10), []record.SequenceRange{{From: 9, To: 9}}, 9, 11, key(t))
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	data, err := seal.Marshal()
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	back, err := record.UnmarshalSeal(data)
	if err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if err := record.VerifyChain([]record.Seal{back}); err == nil {
		// Index 7 alone is not 1, so this must fail on the index, not on the
		// content: the point is that the bytes survive the round trip.
		t.Fatal("a chain that starts at index 7 verified")
	}
	if back.Index != 7 || back.LastSeq != 11 || len(back.Missing) != 1 || back.Missing[0].From != 9 || back.Missing[0].To != 9 {
		t.Fatalf("round trip lost fields: %+v", back)
	}
	if back.Hash != seal.Hash || back.Signature != seal.Signature {
		t.Fatal("round trip changed the seal")
	}
}

// A chain that verifies structurally but carries another issuer must fail the
// pinned check: otherwise anyone with write access to the seal stream could
// append seals under a key of their own and the replay would pass.
func TestVerifyChainSignedPinsTheIssuer(t *testing.T) {
	trusted := key(t)
	other := key(t)
	seal, err := record.BuildSeal(1, record.ZeroHash, entries(2, 1), nil, 1, 2, trusted)
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	trustedHex := hex.EncodeToString(trusted.Public().(ed25519.PublicKey))
	if err := record.VerifyChainSigned([]record.Seal{seal}, trustedHex); err != nil {
		t.Fatalf("the issuer's own seal did not verify: %v", err)
	}
	otherHex := hex.EncodeToString(other.Public().(ed25519.PublicKey))
	if err := record.VerifyChainSigned([]record.Seal{seal}, otherHex); err == nil {
		t.Fatal("a seal by another issuer passed the pinned check")
	}
	if err := record.VerifyChainSigned([]record.Seal{seal}, ""); err != nil {
		t.Fatalf("an empty pin must not fail the structural check: %v", err)
	}
}

// Rotation procedure: trust the new public key first, then change which
// private key seals. Old seals remain signed by the old key, and new seals
// use the new key. A verifier accepts both only while both remain trusted.
func TestVerifyChainTrustedSupportsKeyRotation(t *testing.T) {
	oldKey := key(t)
	newKey := key(t)
	oldPub := hex.EncodeToString(oldKey.Public().(ed25519.PublicKey))
	newPub := hex.EncodeToString(newKey.Public().(ed25519.PublicKey))
	first, err := record.BuildSeal(1, record.ZeroHash, entries(1, 1), nil, 1, 1, oldKey)
	if err != nil {
		t.Fatalf("old seal: %v", err)
	}
	second, secondErr := record.BuildSeal(2, first.Hash, entries(1, 2), nil, 2, 2, newKey)
	if secondErr != nil {
		t.Fatalf("new seal: %v", secondErr)
	}
	verifyErr := record.VerifyChainTrusted([]record.Seal{first, second}, []string{oldPub, newPub})
	if verifyErr != nil {
		t.Fatalf("chain did not verify across rotation: %v", verifyErr)
	}
	oldKeyRemovedErr := record.VerifyChainTrusted([]record.Seal{first, second}, []string{newPub})
	if oldKeyRemovedErr == nil {
		t.Fatal("rotation verified after removing the old key that signed the first seal")
	}
	rogue := key(t)
	rogueSeal, err := record.BuildSeal(1, record.ZeroHash, entries(1, 1), nil, 1, 1, rogue)
	if err != nil {
		t.Fatalf("rogue seal: %v", err)
	}
	rogueErr := record.VerifyChainTrusted([]record.Seal{rogueSeal}, []string{oldPub, newPub})
	if rogueErr == nil {
		t.Fatal("a chain signed by an untrusted key verified")
	}
}

func TestTrustedSignerFileIsAppendableAndDeduplicated(t *testing.T) {
	dir := t.TempDir()
	oldPub, _, err := record.NewSigningKey()
	if err != nil {
		t.Fatal(err)
	}
	newPub, _, newKeyErr := record.NewSigningKey()
	if newKeyErr != nil {
		t.Fatal(newKeyErr)
	}
	path := filepath.Join(dir, "trusted.txt")
	contents := "# Keep historic issuers for old seals.\n" + hex.EncodeToString(oldPub) + "\n" + hex.EncodeToString(newPub) + "\n" + hex.EncodeToString(oldPub) + "\n"
	writeErr := os.WriteFile(path, []byte(contents), 0o600)
	if writeErr != nil {
		t.Fatal(writeErr)
	}
	got, loadErr := record.LoadTrustedSigners(path)
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	if len(got) != 2 || !record.Trusts(got, hex.EncodeToString(oldPub)) || !record.Trusts(got, hex.EncodeToString(newPub)) {
		t.Fatalf("loaded signer list = %v", got)
	}
}
