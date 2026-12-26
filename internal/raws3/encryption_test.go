package raws3

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/rawsync"
)

func encryptedStore(t *testing.T) (*Store, *Store, *Store, string) {
	t.Helper()
	ctx := t.Context()
	dir := filepath.Join(t.TempDir(), "keys")
	require.NoError(t, GenerateKeys(ctx, dir))
	require.ErrorIs(t, GenerateKeys(ctx, dir), os.ErrExist)
	backend, root := historyStore(t)
	id, err := rawsync.NewAuthIdentity(EncryptedPrefix, "test-writer")
	require.NoError(t, err)
	open := func(file string) *Store {
		keys, err := readKeys(ctx, filepath.Join(dir, file))
		require.NoError(t, err)
		return &Store{id: id, objects: backend.objects, mode: backend.mode, keys: keys, checkpoint: filepath.Join(dir, "history")}
	}
	return open("writer.json"), open("reader.json"), open("recovery.json"), root
}

func TestEncryptedHistoryRecovery(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	w, reader, recovery, root := encryptedStore(t)
	require.False(t, w.ReadOnly())
	const source = "sensitive-source"
	const original = "synthetic personal transcript"
	first := putHistoryFile(t, w, source, "", original)
	ref := first.Entries[0].Objects[0]
	require.NoError(t, w.UploadObject(ctx, "claude", ref, strings.NewReader(original)))
	receipt, err := w.CommitManifest(ctx, first)
	require.NoError(t, err)
	retry, err := w.CommitManifest(ctx, first)
	require.NoError(t, err)
	require.False(t, retry.Created)
	require.Equal(t, receipt.Receipt, retry.Receipt)
	next := putHistoryFile(t, w, source, receipt.Receipt, original+" v2")
	second, err := w.CommitManifest(ctx, next)
	require.NoError(t, err)
	require.Equal(t, int64(2), second.Generation)
	for _, key := range []string{w.objectKey(ref.SHA256), w.commitKey(first, 1)} {
		wire, err := os.ReadFile(filepath.Join(root, key))
		require.NoError(t, err)
		for _, secret := range []string{ref.SHA256, receipt.Receipt, source, original, first.Entries[0].Path} {
			require.NotContains(t, key, secret)
			require.NotContains(t, string(wire), secret)
		}
	}
	for _, r := range []*Store{reader, recovery} {
		require.True(t, r.ReadOnly())
		require.Error(t, r.UploadObject(ctx, "claude", ref, strings.NewReader(original)))
		_, err := r.CommitManifest(ctx, first)
		require.Error(t, err)
		for id, want := range map[string]string{receipt.Receipt: original, "": original + " v2"} {
			dest := filepath.Join(t.TempDir(), "restore")
			report, err := r.Restore(ctx, dest, id)
			require.NoError(t, err)
			require.True(t, report.Verified)
			got, err := os.ReadFile(filepath.Join(dest, "claude", "root-a", "demo", "one.jsonl"))
			require.NoError(t, err)
			require.Equal(t, want, string(got))
		}
	}
	require.NoError(t, os.Remove(filepath.Join(root, w.commitKey(next, 2))))
	_, err = reader.Catalog(ctx)
	require.ErrorContains(t, err, "missing a checkpointed generation")
	_, err = w.CommitManifest(ctx, next)
	require.ErrorContains(t, err, "missing a checkpointed generation")
}

func TestEncryptedPayloadBounds(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	w, reader, _, _ := encryptedStore(t)
	for _, n := range []int{0, 1, 65535, 65536, 65537, 1 << 20} {
		data := bytes.Repeat([]byte{'x'}, n)
		sum := sha256.Sum256(data)
		ref := rawsync.ObjectRef{SHA256: hex.EncodeToString(sum[:]), Length: int64(n)}
		require.NoError(t, w.UploadObject(ctx, "claude", ref, bytes.NewReader(data)))
		var restored bytes.Buffer
		_, err := reader.CopyObject(ctx, reader.id.TenantID, ref, &restored)
		require.NoError(t, err)
		require.Equal(t, string(data), restored.String())
		ref.Length++
		require.Error(t, w.UploadObject(ctx, "claude", ref, bytes.NewReader(data)))
		_, err = reader.CopyObject(ctx, reader.id.TenantID, ref, &restored)
		require.Error(t, err)
	}
}

func TestEncryptedHistoryTampering(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	w, reader, recovery, root := encryptedStore(t)
	m := putHistoryFile(t, w, "private", "", "sample")
	_, err := w.CommitManifest(ctx, m)
	require.NoError(t, err)
	_, wrong, _, _ := encryptedStore(t)
	wrong.objects = w.objects
	wrong.checkpoint = ""
	_, err = wrong.Catalog(ctx)
	require.ErrorContains(t, err, "decryption failed")
	reader.keys.public = wrong.keys.public
	_, err = reader.Catalog(ctx)
	require.ErrorContains(t, err, "writer signature")
	for _, key := range []string{w.objectKey(m.Entries[0].Objects[0].SHA256), w.commitKey(m, 1)} {
		path := filepath.Join(root, key)
		wire, err := os.ReadFile(path)
		require.NoError(t, err)
		wire[len(wire)-1] ^= 1
		require.NoError(t, os.WriteFile(path, wire, 0o600))
		dest := filepath.Join(t.TempDir(), "restore")
		_, err = recovery.Restore(ctx, dest, "")
		require.Error(t, err)
		require.NoDirExists(t, dest)
	}
}

func TestPrivateArchiveKeyFiles(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir := filepath.Join(t.TempDir(), "keys")
	require.NoError(t, GenerateKeys(ctx, dir))
	path := filepath.Join(dir, "writer.json")
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	var cfg keyFile
	require.NoError(t, json.Unmarshal(raw, &cfg))
	cfg.SigningSeed[0] ^= 1
	changed, err := json.Marshal(cfg)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, changed, 0o600))
	_, err = readKeys(ctx, path)
	require.ErrorIs(t, err, errInvalidKey)
	if runtime.GOOS != "windows" {
		require.NoError(t, os.WriteFile(path, raw, 0o600))
		require.NoError(t, os.Chmod(path, 0o644))
		_, err = readKeys(ctx, path)
		require.ErrorContains(t, err, "private regular file")
	}
}
