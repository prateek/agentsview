package raws3

import (
	"crypto/ed25519"
	"crypto/sha256"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReplicaRequiresExactSignedHead(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	writer, primary, replica, source := encryptedStore(t)
	primary.endpoint = "https://primary.example"
	replica.endpoint = "https://replica.example"
	copyStore, copyRoot := historyStore(t)
	replica.objects, replica.mode = copyStore.objects, copyStore.mode

	first := putHistoryFile(t, writer, "source", "", "first")
	initial, err := writer.CommitManifest(ctx, first)
	require.NoError(t, err)
	stale, err := os.ReadFile(writer.checkpoint)
	require.NoError(t, err)
	next := putHistoryFile(t, writer, "source", initial.Receipt, "second")
	_, err = writer.CommitManifest(ctx, next)
	require.NoError(t, err)
	current, err := os.ReadFile(writer.checkpoint)
	require.NoError(t, err)
	revisions, err := primary.Catalog(ctx)
	require.NoError(t, err)
	require.Len(t, revisions, 2)
	rev := revisions[1]

	require.ErrorContains(t, primary.CheckReplica(ctx, replica), "replica catalog")
	require.NoError(t, os.CopyFS(copyRoot, os.DirFS(source)))
	require.NoError(t, primary.CheckReplica(ctx, replica))
	require.NoError(t, replica.CheckRemovalMode(ctx))
	public, _, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	digest, err := replica.ProtectionCheckpoint(ctx, rev, public)
	require.NoError(t, err)
	require.Equal(t, sha256.Sum256(current), digest)
	for _, invalid := range [][]byte{nil, writer.keys.public} {
		_, err = replica.ProtectionCheckpoint(ctx, rev, invalid)
		require.ErrorContains(t, err, "distinct")
	}
	for _, invalid := range []Revision{
		revisions[0],
		{ID: rev.ID, Generation: 1, Latest: true},
		{ID: rev.ID, Generation: rev.Generation, Latest: false},
	} {
		_, err = replica.ProtectionCheckpoint(ctx, invalid, public)
		require.ErrorContains(t, err, "does not pin")
	}

	// The old signature still validates the newer catalog for browsing.
	// It must never authorize removal of the newer revision.
	require.NoError(t, os.WriteFile(writer.checkpoint, stale, 0o600))
	require.NoError(t, primary.CheckReplica(ctx, replica))
	_, err = replica.ProtectionCheckpoint(ctx, rev, public)
	require.ErrorContains(t, err, "does not pin")
	require.NoError(t, os.Remove(writer.checkpoint))
	_, err = replica.ProtectionCheckpoint(ctx, rev, public)
	require.ErrorContains(t, err, "cannot verify")
	require.NoFileExists(t, writer.checkpoint)

	require.NoError(t, os.WriteFile(writer.checkpoint, current, 0o600))
	require.NoError(t, os.Remove(filepath.Join(copyRoot, writer.commitKey(first, 1))))
	require.ErrorContains(t, primary.CheckReplica(ctx, replica), "replica catalog")
	_, err = primary.Catalog(ctx)
	require.NoError(t, err)
	require.NoError(t, os.Remove(filepath.Join(copyRoot, modeKey)))
	require.Error(t, replica.CheckRemovalMode(ctx))
	require.NoError(t, primary.CheckRemovalMode(ctx))

	replica.checkpoint = ""
	require.ErrorContains(t, primary.CheckReplica(ctx, replica), "signed checkpoint")
}

func TestReplicaRequiresSeparateReaderOfSameEncryptedArchive(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	primary, _ := historyStore(t)
	replica, _ := historyStore(t)
	primary.endpoint, replica.endpoint = "https://primary.example", "https://copy.example"
	primary.readOnly = true
	require.ErrorContains(t, primary.CheckReplica(ctx, replica), "read-only")
	replica.readOnly = true
	require.ErrorContains(t, primary.CheckReplica(ctx, primary), "different endpoints")
	require.ErrorContains(t, primary.CheckReplica(ctx, replica), "encryption")
	replica.id.DeviceID = "another-bucket"
	require.ErrorContains(t, primary.CheckReplica(ctx, replica), "preserve")
}
