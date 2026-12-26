package raws3

import (
	"context"
	"crypto/ed25519"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/rawsync"
)

func checkpointStores(t *testing.T) (*Store, *Store) {
	t.Helper()
	pub, signer, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	id, err := rawsync.NewAuthIdentity("archive", "synthetic")
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "checkpoint")
	writer := &Store{id: id, checkpoint: path, keys: &archiveKeys{public: pub, signer: signer}}
	reader := &Store{id: id, checkpoint: path, keys: &archiveKeys{public: pub}}
	return writer, reader
}

func TestCheckpointRequiresPreviouslySeenHeads(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	writer, reader := checkpointStores(t)
	history := []Revision{
		{ID: "first", Generation: 1, Latest: true},
		{ID: "other-source", Generation: 1, Latest: true},
	}
	require.ErrorIs(t, reader.checkCheckpoint(ctx, nil), os.ErrNotExist)
	require.ErrorIs(t, writer.checkCheckpoint(ctx, history), os.ErrNotExist)
	require.NoError(t, writer.checkCheckpoint(ctx, nil))
	require.NoError(t, writer.advanceCheckpoint(ctx, history))
	require.NoError(t, reader.checkCheckpoint(ctx, history))
	require.ErrorContains(t, reader.advanceCheckpoint(ctx, history), "writer key")

	history[0].Latest = false
	history = append(history, Revision{ID: "second", Generation: 2, Latest: true})
	require.NoError(t, reader.checkCheckpoint(ctx, history))
	require.NoError(t, writer.advanceCheckpoint(ctx, history))
	before, err := os.ReadFile(writer.checkpoint)
	require.NoError(t, err)
	for _, rollback := range [][]Revision{
		nil,
		history[:2],
		{history[0], history[2]},
		{history[0], history[1], {ID: "divergent", Generation: 2, Latest: true}},
	} {
		require.ErrorContains(t, reader.checkCheckpoint(ctx, rollback), "missing a checkpointed generation")
		require.ErrorContains(t, writer.advanceCheckpoint(ctx, rollback), "missing a checkpointed generation")
	}
	after, err := os.ReadFile(writer.checkpoint)
	require.NoError(t, err)
	require.Equal(t, before, after)
}

func TestCheckpointRejectsWrongArchiveAndTampering(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	writer, reader := checkpointStores(t)
	require.NoError(t, writer.checkCheckpoint(ctx, nil))
	reader.id.DeviceID = "another-bucket"
	require.ErrorContains(t, reader.checkCheckpoint(ctx, nil), "wrong archive")
	reader.id = writer.id
	other, _ := checkpointStores(t)
	other.checkpoint = writer.checkpoint
	require.ErrorContains(t, other.checkCheckpoint(ctx, nil), "signature")
	data, err := os.ReadFile(writer.checkpoint)
	require.NoError(t, err)
	data[len(data)-1] ^= 1
	require.NoError(t, os.WriteFile(writer.checkpoint, data, 0o600))
	require.ErrorContains(t, reader.checkCheckpoint(ctx, nil), "signature")
	require.NoError(t, os.WriteFile(writer.checkpoint, data[:5], 0o600))
	require.ErrorContains(t, writer.checkCheckpoint(ctx, nil), "size")
}

func TestCheckpointDisabledAndCanceled(t *testing.T) {
	t.Parallel()
	store := &Store{}
	require.NoError(t, store.checkCheckpoint(t.Context(), nil))
	require.NoError(t, store.advanceCheckpoint(t.Context(), nil))
	store.checkpoint = filepath.Join(t.TempDir(), "checkpoint")
	require.ErrorContains(t, store.checkCheckpoint(t.Context(), nil), "archive keys")
	writer, _ := checkpointStores(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, writer.advanceCheckpoint(ctx, nil), context.Canceled)
	require.NoFileExists(t, writer.checkpoint)
}
