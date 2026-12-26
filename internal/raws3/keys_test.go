package raws3

import (
	"bytes"
	"encoding/json/v2"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"filippo.io/age"
	"github.com/stretchr/testify/require"
)

func TestArchiveKeyCompatibility(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir := filepath.Join(t.TempDir(), "keys")
	require.NoError(t, GenerateKeys(ctx, dir))
	writer := filepath.Join(dir, "writer.json")
	data, err := os.ReadFile(writer)
	require.NoError(t, err)
	var cfg keyFile
	require.NoError(t, json.Unmarshal(data, &cfg))
	read := func(cfg keyFile) (*archiveKeys, error) {
		t.Helper()
		raw, err := json.Marshal(cfg)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(writer, raw, 0o600))
		return readKeys(ctx, writer)
	}
	keys, err := read(cfg)
	require.NoError(t, err)
	require.IsType(t, &age.HybridIdentity{}, keys.identity)
	for _, rec := range keys.recipients {
		require.IsType(t, &age.HybridRecipient{}, rec)
	}

	// Recreate the original writer, reader and recovery file format.
	var old [3]*age.X25519Identity
	for i := range old {
		old[i], err = age.GenerateX25519Identity() //nolint:staticcheck // SA1019: fixture for legacy X25519 key files.
		require.NoError(t, err)
	}
	for _, other := range []string{cfg.Recipients[0], old[2].Recipient().String(), "invalid"} {
		cfg.Recipients[2] = other
		_, err = read(cfg)
		require.ErrorIs(t, err, errInvalidKey)
	}
	for i := range old {
		cfg.Recipients[i] = old[i].Recipient().String()
	}
	cfg.Identity = old[0].String()
	keys, err = read(cfg)
	require.NoError(t, err)
	ciphertext, err := age.EncryptReader(strings.NewReader("legacy data"), keys.recipients...)
	require.NoError(t, err)
	wire, err := io.ReadAll(ciphertext)
	require.NoError(t, err)
	for i, id := range old {
		cfg.Identity = id.String()
		if i != 0 {
			cfg.SigningSeed = nil
		}
		reader, err := read(cfg)
		require.NoError(t, err)
		plaintext, err := age.Decrypt(bytes.NewReader(wire), reader.identity)
		require.NoError(t, err)
		got, err := io.ReadAll(plaintext)
		require.NoError(t, err)
		require.Equal(t, "legacy data", string(got))
	}
}
