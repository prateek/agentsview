package raws3

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.kenn.io/kit/objectstore"
)

// Account for other sources without constructing an entire 128 MiB history.
// Only the writer sees this extra metadata. Readers use the real backend.
type reservedCatalog struct {
	objectBackend
	prefix string
	size   int64
}

func (s reservedCatalog) ListPage(ctx context.Context, prefix, token string, limit int) (objectstore.Page, error) {
	p, err := s.objectBackend.ListPage(ctx, prefix, token, limit)
	if prefix == s.prefix && token == "" {
		p.Objects = append(p.Objects, objectstore.Metadata{Key: prefix + "reserved", Size: s.size})
	}
	return p, err
}

func TestArchiveStopsAtCatalogLimit(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	w, reader, _, root := encryptedStore(t)
	w.checkpoint, reader.checkpoint = "", ""
	first := putHistoryFile(t, w, "one", "", "old")
	receipt, err := w.CommitManifest(ctx, first)
	require.NoError(t, err)
	original, err := w.objects.Inspect(ctx, w.commitKey(first, 1))
	require.NoError(t, err)

	// A fresh writer sees the existing catalog. A plain manifest might fit
	// but the encoded record (including age and signature) cannot.
	w.commits = nil
	w.objects = reservedCatalog{w.objects, "commits/", maxCatalogBytes - original.Size - 600}
	retry, err := w.CommitManifest(ctx, first)
	require.NoError(t, err)
	require.Equal(t, receipt.Receipt, retry.Receipt)
	second := putHistoryFile(t, w, "two", "", "new")
	_, err = w.CommitManifest(ctx, second)
	require.ErrorContains(t, err, "catalog exceeds")
	require.NoFileExists(t, filepath.Join(root, w.commitKey(second, 1)))
	_, err = reader.Restore(ctx, filepath.Join(t.TempDir(), "restore"), receipt.ManifestID)
	require.NoError(t, err)
}

func TestArchiveCountsEveryNewCommit(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	w, _ := historyStore(t)
	w.commits = &catalogSize{count: maxCatalogRows - 1}
	first := putHistoryFile(t, w, "one", "", "original")
	_, err := w.CommitManifest(ctx, first)
	require.NoError(t, err)
	_, err = w.CommitManifest(ctx, first)
	require.NoError(t, err)
	_, err = w.CommitManifest(ctx, putHistoryFile(t, w, "two", "", "more"))
	require.ErrorContains(t, err, "catalog exceeds")
	history, err := w.Catalog(ctx)
	require.NoError(t, err)
	require.Len(t, history, 1)
}

func TestSnapshotStopsAtCatalogLimit(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	w, root := historyStore(t)
	const first = "snapshots/0123456789abcdef0123456789abcdef"
	const second = "snapshots/fedcba9876543210fedcba9876543210"
	value := []byte("snapshot")
	require.NoError(t, w.writeSnapshotRecord(ctx, first, value))
	row, err := w.objects.Inspect(ctx, first)
	require.NoError(t, err)
	w.objects = reservedCatalog{w.objects, snapshotPrefix, maxCatalogBytes - row.Size}
	require.NoError(t, w.writeSnapshotRecord(ctx, first, value))
	require.ErrorContains(t, w.writeSnapshotRecord(ctx, second, value), "catalog exceeds")
	require.NoFileExists(t, filepath.Join(root, second))
}
