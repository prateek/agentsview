package raws3

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestProtectedSnapshotRecords(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	writer, reader, recovery, root := encryptedStore(t)
	const first = "snapshots/0123456789abcdef0123456789abcdef"
	const other = "snapshots/fedcba9876543210fedcba9876543210"
	data := []byte("confidential synthetic snapshot")
	require.NoError(t, writer.writeSnapshotRecord(ctx, first, data))
	require.NoError(t, writer.writeSnapshotRecord(ctx, first, data))
	require.Error(t, writer.writeSnapshotRecord(ctx, first, []byte("replaced")))
	require.Error(t, writer.writeSnapshotRecord(ctx, "objects/invalid", data))
	require.Error(t, writer.writeSnapshotRecord(ctx, other, bytes.Repeat([]byte{'x'}, maxRecordBytes+1)))
	require.Error(t, reader.writeSnapshotRecord(ctx, other, data))
	keys, err := reader.listSnapshotRecords(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{first}, keys)
	value, err := recovery.readSnapshotRecord(ctx, first)
	require.NoError(t, err)
	require.Equal(t, data, value)
	wire, err := os.ReadFile(filepath.Join(root, first))
	require.NoError(t, err)
	require.NotContains(t, string(wire), string(data))
	require.NoError(t, os.WriteFile(filepath.Join(root, other), wire, 0o600))
	_, err = recovery.readSnapshotRecord(ctx, other)
	require.ErrorContains(t, err, "writer signature")
}

func TestPlainSnapshotRejectsDamagedInventory(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store, root := historyStore(t)
	const key = "snapshots/0123456789abcdef0123456789abcdef"
	body := []byte("inventory")
	require.NoError(t, store.writeSnapshotRecord(ctx, key, body))
	original, err := store.readSnapshotRecord(ctx, key)
	require.NoError(t, err)
	require.Equal(t, body, original)
	path := filepath.Join(root, key)
	damaged, err := os.ReadFile(path)
	require.NoError(t, err)
	damaged[len(damaged)-1] ^= 1
	require.NoError(t, os.WriteFile(path, damaged, 0o600))
	_, err = store.readSnapshotRecord(ctx, key)
	require.ErrorContains(t, err, "damaged")
}
