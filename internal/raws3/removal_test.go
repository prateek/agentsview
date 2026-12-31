package raws3

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCheckRemovalRequiresEncryptedReader(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	writer, reader, recovery, _ := encryptedStore(t)
	_, err := writer.CommitManifest(ctx, putHistoryFile(t, writer, "source", "", "first"))
	require.NoError(t, err)
	revs, err := reader.Catalog(ctx)
	require.NoError(t, err)
	require.Len(t, revs, 1)
	rev := revs[0]
	require.NoError(t, reader.CheckRemoval(ctx, rev))
	require.NoError(t, recovery.CheckRemoval(ctx, rev))

	plain, _ := historyStore(t)
	plain.readOnly = true
	reader.checkpoint = ""
	for _, store := range []*Store{plain, writer, reader} {
		require.ErrorContains(t, store.CheckRemoval(ctx, rev), "encrypted read-only archive")
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, recovery.CheckRemoval(canceled, rev), context.Canceled)
}

func TestCheckRemovalRequiresExactSignedHead(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	writer, reader, _, _ := encryptedStore(t)
	first, err := writer.CommitManifest(ctx, putHistoryFile(t, writer, "source", "", "first"))
	require.NoError(t, err)
	revs, err := reader.Catalog(ctx)
	require.NoError(t, err)
	require.Len(t, revs, 1)
	old := revs[0]
	stale, err := os.ReadFile(writer.checkpoint)
	require.NoError(t, err)

	_, err = writer.CommitManifest(ctx, putHistoryFile(t, writer, "source", first.Receipt, "second"))
	require.NoError(t, err)
	current, err := os.ReadFile(writer.checkpoint)
	require.NoError(t, err)
	revs, err = reader.Catalog(ctx)
	require.NoError(t, err)
	require.Len(t, revs, 2)
	rev := revs[1]
	require.NoError(t, reader.CheckRemoval(ctx, rev))
	changed := rev
	changed.Manifest.Entries = slices.Clone(rev.Manifest.Entries)
	changed.Manifest.Entries[0].Path = "other.jsonl"
	for _, invalid := range []Revision{
		revs[0],
		changed,
		{ID: rev.ID, Manifest: rev.Manifest, Generation: 1, Latest: true},
		{ID: rev.ID, Manifest: rev.Manifest, Generation: rev.Generation, Latest: false},
		{ID: old.ID, Manifest: rev.Manifest, Generation: rev.Generation, Latest: true},
	} {
		require.Error(t, reader.CheckRemoval(ctx, invalid))
	}

	// The stale signature suffices for browsing. It cannot authorize the new
	// head or the previously selected revision that still claims to be latest.
	require.NoError(t, os.WriteFile(writer.checkpoint, stale, 0o600))
	_, err = reader.Catalog(ctx)
	require.NoError(t, err)
	listings := &countListings{objectBackend: reader.objects}
	reader.objects = listings
	modeReads := 0
	reader.mode = checkpointChange{reader.mode, func() error {
		modeReads++
		return nil
	}}
	require.ErrorContains(t, reader.CheckRemoval(ctx, rev), "does not pin")
	require.Zero(t, modeReads)
	require.Zero(t, listings.rows)
	require.ErrorContains(t, reader.CheckRemoval(ctx, old), "head changed")
	require.Positive(t, modeReads)
	require.Positive(t, listings.rows)

	wrongGeneration := rev
	wrongGeneration.Generation--
	require.NoError(t, writer.writeCheckpoint(ctx, []Revision{wrongGeneration}, false))
	require.ErrorContains(t, reader.CheckRemoval(ctx, rev), "does not pin")

	current[0] ^= 1
	require.NoError(t, os.WriteFile(writer.checkpoint, current, 0o600))
	require.ErrorContains(t, reader.CheckRemoval(ctx, rev), "cannot verify signed checkpoint")
	require.NoError(t, os.Remove(writer.checkpoint))
	err = reader.CheckRemoval(ctx, rev)
	require.ErrorContains(t, err, "cannot verify signed checkpoint")
	assert.NotContains(t, err.Error(), writer.checkpoint)
	assert.NoFileExists(t, writer.checkpoint)
}

func TestCheckRemovalReadsLiveMarkerAndSelectedHead(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	writer, reader, _, root := encryptedStore(t)
	first, err := writer.CommitManifest(ctx, putHistoryFile(t, writer, "source", "", "first"))
	require.NoError(t, err)
	second := putHistoryFile(t, writer, "source", first.Receipt, "second")
	_, err = writer.CommitManifest(ctx, second)
	require.NoError(t, err)

	backend := &countedCatalog{objectBackend: reader.objects, root: root}
	reader.objects = backend
	reader.UseCatalogCache(t.TempDir())
	revs, err := reader.Catalog(ctx)
	require.NoError(t, err)
	require.Len(t, revs, 2)
	rev := revs[1]
	_, err = writer.CommitManifest(ctx, putHistoryFile(t, writer, "other", "", "other"))
	require.NoError(t, err)
	listings := &countListings{objectBackend: backend}
	reader.objects = listings
	backend.commits.Store(0)
	require.NoError(t, reader.CheckRemoval(ctx, rev))
	assert.Equal(t, 2, listings.rows)
	assert.Equal(t, int64(1), backend.commits.Load())
	assert.Zero(t, backend.payloads.Load())

	marker := filepath.Join(root, modeKey)
	require.NoError(t, os.Remove(marker))
	require.ErrorContains(t, reader.CheckRemoval(ctx, rev), "archive mode marker")
	assert.NoFileExists(t, marker)
	wrong := writer.modeValue()
	wrong[len(wrong)-1] ^= 1
	require.NoError(t, os.WriteFile(marker, wrong, 0o600))
	require.ErrorContains(t, reader.CheckRemoval(ctx, rev), "archive mode marker")
	require.NoError(t, os.WriteFile(marker, writer.modeValue(), 0o600))

	firstSlot := filepath.Join(root, writer.commitKey(second, 1))
	invalidSlot := filepath.Join(root, writer.commitKey(second, 0))
	require.NoError(t, os.Rename(firstSlot, invalidSlot))
	require.ErrorContains(t, reader.CheckRemoval(ctx, rev), "source sequence changed")
	require.NoError(t, os.Rename(invalidSlot, firstSlot))

	head := filepath.Join(root, writer.commitKey(second, 2))
	wire, err := os.ReadFile(head)
	require.NoError(t, err)
	wire[len(wire)-1] ^= 1
	require.NoError(t, os.WriteFile(head, wire, 0o600))
	require.ErrorContains(t, reader.CheckRemoval(ctx, rev), "cannot verify current archive head")
	require.NoError(t, os.Remove(firstSlot))
	require.ErrorContains(t, reader.CheckRemoval(ctx, rev), "head changed")
	require.NoError(t, os.Remove(head))
	require.ErrorContains(t, reader.CheckRemoval(ctx, rev), "head changed")
}

type checkpointChange struct {
	objectBackend
	change func() error
}

func (b checkpointChange) OpenRange(ctx context.Context, key, revision string, offset, length int64) (io.ReadCloser, error) {
	if err := b.change(); err != nil {
		return nil, err
	}
	return b.objectBackend.OpenRange(ctx, key, revision, offset, length)
}

func TestCheckRemovalRejectsCheckpointChangeDuringHeadRead(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	writer, reader, _, _ := encryptedStore(t)
	_, err := writer.CommitManifest(ctx, putHistoryFile(t, writer, "source", "", "first"))
	require.NoError(t, err)
	revs, err := reader.Catalog(ctx)
	require.NoError(t, err)
	require.Len(t, revs, 1)
	reader.objects = checkpointChange{reader.objects, func() error { return writer.writeCheckpoint(ctx, nil, false) }}
	require.ErrorContains(t, reader.CheckRemoval(ctx, revs[0]), "does not pin")
}
