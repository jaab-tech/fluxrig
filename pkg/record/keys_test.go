// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package record_test

import (
	"crypto/ed25519"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/record"
)

func TestKeyFilesAndRotationBundle(t *testing.T) {
	dir := t.TempDir()
	oldPrivatePath := filepath.Join(dir, "record-old.key")
	oldPublicPath := filepath.Join(dir, "record-old.key.pub")
	oldPublic, oldPrivate, err := record.NewSigningKey()
	require.NoError(t, err)
	require.NoError(t, record.WriteSigningKey(oldPrivatePath, oldPrivate))
	require.NoError(t, record.WritePublicKey(oldPublicPath, oldPublic))

	info, err := os.Stat(oldPrivatePath)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm(), "private key file must be owner-only")
	require.NoError(t, os.Chmod(oldPrivatePath, 0o644))
	require.NoError(t, record.WriteSigningKey(oldPrivatePath, oldPrivate))
	info, err = os.Stat(oldPrivatePath)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm(), "overwrite must not keep a permissive private-key mode")
	gotPrivate, err := record.LoadSigningKey(oldPrivatePath)
	require.NoError(t, err)
	require.Equal(t, oldPrivate, gotPrivate)

	// Before rotation, the trust bundle has one issuer.
	trustedPath := filepath.Join(dir, "trusted.txt")
	oldLine := hex.EncodeToString(oldPublic)
	require.NoError(t, os.WriteFile(trustedPath, []byte("# current issuer\n"+oldLine+"\n"), 0o600))
	trusted, err := record.LoadTrustedSigners(trustedPath)
	require.NoError(t, err)
	require.True(t, record.Trusts(trusted, oldLine))
	active, err := record.RequireTrustedSigner(oldPrivate, trusted)
	require.NoError(t, err)
	require.Equal(t, oldLine, active)

	// Rotation: write the new public key to a temporary file, append it to the
	// trust bundle on every Mixer, then switch signing_key_file to the new key.
	// Keep the old key in the bundle so the historical chain still verifies.
	newPublic, newPrivate, err := record.NewSigningKey()
	require.NoError(t, err)
	newPrivatePath := filepath.Join(dir, "record-new.key")
	newPublicPath := filepath.Join(dir, "record-new.key.pub")
	require.NoError(t, record.WriteSigningKey(newPrivatePath, newPrivate))
	require.NoError(t, record.WritePublicKey(newPublicPath, newPublic))
	newLine := hex.EncodeToString(newPublic)
	if _, err = record.RequireTrustedSigner(newPrivate, trusted); err == nil {
		t.Fatal("new private key passed before its public key entered the trust list")
	}
	require.NoError(t, os.WriteFile(trustedPath, []byte(oldLine+"\n"+newLine+"\n"), 0o600))
	trusted, err = record.LoadTrustedSigners(trustedPath)
	require.NoError(t, err)
	require.Len(t, trusted, 2)
	require.True(t, record.Trusts(trusted, oldLine))
	require.True(t, record.Trusts(trusted, newLine))
	active, err = record.RequireTrustedSigner(newPrivate, trusted)
	require.NoError(t, err)
	require.Equal(t, newLine, active)
	require.Equal(t, ed25519.PrivateKeySize, len(newPrivate))
}

func TestTrustedSignerFileRejectsMalformedLine(t *testing.T) {
	path := filepath.Join(t.TempDir(), "trusted.txt")
	require.NoError(t, os.WriteFile(path, []byte("not-hex\n"), 0o600))
	if _, err := record.LoadTrustedSigners(path); err == nil {
		t.Fatal("malformed public key line was accepted")
	}
}
