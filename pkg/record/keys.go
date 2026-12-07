// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package record

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// keyPEMType names the Ed25519 private key file, so a mounted secret says what
// it is. PKCS 8 is what x509.MarshalPKCS8PrivateKey writes.
const keyPEMType = "PRIVATE KEY"

// LoadSigningKey reads an Ed25519 private key from a PEM file.
func LoadSigningKey(path string) (ed25519.PrivateKey, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("record: read the signing key: %w", err)
	}
	block, _ := pem.Decode(raw)
	if block == nil {
		return nil, fmt.Errorf("record: %s is not a PEM file", path)
	}
	key, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("record: parse the signing key: %w", err)
	}
	priv, ok := key.(ed25519.PrivateKey)
	if !ok {
		return nil, fmt.Errorf("record: %s holds %T, not an Ed25519 key", path, key)
	}
	if len(priv) != ed25519.PrivateKeySize {
		return nil, ErrNoSigner
	}
	return priv, nil
}

// WriteSigningKey writes an Ed25519 private key as PKCS 8 PEM, readable by its
// owner only. The caller generates the key.
func WriteSigningKey(path string, priv ed25519.PrivateKey) error {
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		return fmt.Errorf("record: encode the signing key: %w", err)
	}
	block := pem.EncodeToMemory(&pem.Block{Type: keyPEMType, Bytes: der})
	// A signing key is a secret. The operator mounts it; a world-readable file
	// in the tree would be the one warning this package cannot give at boot.
	return writeKeyFile(path, block, 0o600)
}

// WritePublicKey writes the public half as one lowercase hex line. It is a
// trust anchor, not a secret. The operator distributes this file to every
// Mixer as record.trusted_signers_file.
func WritePublicKey(path string, pub ed25519.PublicKey) error {
	if len(pub) != ed25519.PublicKeySize {
		return fmt.Errorf("record: public key has %d bytes, want %d", len(pub), ed25519.PublicKeySize)
	}
	return writeKeyFile(path, []byte(hex.EncodeToString(pub)+"\n"), 0o644)
}

func writeKeyFile(path string, data []byte, mode os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("record: create key directory: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ".record-key-*")
	if err != nil {
		return fmt.Errorf("record: create temporary key file: %w", err)
	}
	tmpPath := tmp.Name()
	defer func() { _ = os.Remove(tmpPath) }()
	if err := tmp.Chmod(mode); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("record: set key file mode: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("record: write key file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("record: sync key file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("record: close key file: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("record: replace key file: %w", err)
	}
	return nil
}

// LoadTrustedSigners reads one Ed25519 public key per line, as lowercase or
// uppercase hex. Blank lines and # comments are ignored. Keep old keys in this
// file after a rotation: old seals stay signed by the old issuer.
func LoadTrustedSigners(path string) ([]string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("record: read the trusted signers file: %w", err)
	}
	seen := map[string]struct{}{}
	var out []string
	for lineNo, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		b, err := hex.DecodeString(line)
		if err != nil || len(b) != ed25519.PublicKeySize {
			return nil, fmt.Errorf("record: trusted signers line %d must be a %d-byte Ed25519 public key in hex", lineNo+1, ed25519.PublicKeySize)
		}
		canonical := hex.EncodeToString(b)
		if _, ok := seen[canonical]; ok {
			continue
		}
		seen[canonical] = struct{}{}
		out = append(out, canonical)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("record: trusted signers file %s has no public keys", path)
	}
	return out, nil
}

// Trusts reports whether signer is in a list returned by LoadTrustedSigners.
func Trusts(trusted []string, signer string) bool {
	for _, key := range trusted {
		if key == signer {
			return true
		}
	}
	return false
}

// SigningKeyID is the lowercase hex Ed25519 public key that a seal carries as
// its signer identity.
func SigningKeyID(private ed25519.PrivateKey) (string, error) {
	if len(private) != ed25519.PrivateKeySize {
		return "", ErrNoSigner
	}
	return hex.EncodeToString(private.Public().(ed25519.PublicKey)), nil
}

// RequireTrustedSigner prevents a Mixer from sealing with a key its verifier
// set does not trust. It also makes a rolling rotation safe: deploy the new
// trust set before the new private key.
func RequireTrustedSigner(private ed25519.PrivateKey, trusted []string) (string, error) {
	id, err := SigningKeyID(private)
	if err != nil {
		return "", err
	}
	if !Trusts(trusted, id) {
		return "", fmt.Errorf("record: active signing key %s is not in the trusted signer list", id)
	}
	return id, nil
}

// NewSigningKey returns a fresh Ed25519 key pair.
func NewSigningKey() (ed25519.PublicKey, ed25519.PrivateKey, error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, nil, fmt.Errorf("record: generate the signing key: %w", err)
	}
	return pub, priv, nil
}
