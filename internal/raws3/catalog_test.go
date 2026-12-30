package raws3

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"go.kenn.io/kit/objectstore"
)

// Supply immutable revision validators like S3's ETag to the local fixture.
// An unversioned listing exercises the conservative fallback.
type countedCatalog struct {
	objectBackend
	unversioned bool
	commits     atomic.Int64
	payloads    atomic.Int64
	stopAfter   int64
	root        string
}

func (b *countedCatalog) ListPage(ctx context.Context, prefix, token string, limit int) (objectstore.Page, error) {
	page, err := b.objectBackend.ListPage(ctx, prefix, token, limit)
	if err != nil || b.unversioned {
		return page, err
	}
	for i, m := range page.Objects {
		data, err := os.ReadFile(filepath.Join(b.root, m.Key))
		if err != nil {
			return objectstore.Page{}, err
		}
		digest := sha256.Sum256(data)
		page.Objects[i].Revision = hex.EncodeToString(digest[:])
	}
	return page, nil
}

func (b *countedCatalog) Publish(ctx context.Context, key string, src io.ReadSeeker, size int64, digest [32]byte) (objectstore.Receipt, error) {
	receipt, err := b.objectBackend.Publish(ctx, key, src, size, digest)
	receipt.Object.Revision = hex.EncodeToString(digest[:])
	return receipt, err
}

func (b *countedCatalog) OpenRange(ctx context.Context, key, _ string, offset, length int64) (io.ReadCloser, error) {
	switch {
	case strings.HasPrefix(key, "commits/"):
		if n := b.commits.Add(1); b.stopAfter != 0 && n > b.stopAfter {
			return nil, context.DeadlineExceeded
		}
	case strings.HasPrefix(key, "objects/"):
		b.payloads.Add(1)
	}
	return b.objectBackend.OpenRange(ctx, key, "", offset, length)
}

func TestCatalogRepeatedReads(t *testing.T) {
	t.Parallel()
	for _, n := range []int{1, 24} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			writer, reader, restart, root := encryptedStore(t)
			b := &countedCatalog{objectBackend: writer.objects, root: root}
			writer.objects, reader.objects, restart.objects = b, b, b
			cache := t.TempDir()
			reader.UseCatalogCache(cache)
			restart.UseCatalogCache(cache)
			var first string
			for i := range n {
				m := putHistoryFile(t, writer, fmt.Sprintf("private-source-%d", i), "", "one")
				proof, err := writer.CommitManifest(ctx, m)
				require.NoError(t, err)
				if i == 0 {
					first = proof.Receipt
				}
			}
			require.Zero(t, b.commits.Load(), "writer already holds the verified receipts")
			revs, err := reader.Catalog(ctx)
			require.NoError(t, err)
			require.Len(t, revs, n)
			require.Equal(t, int64(n), b.commits.Swap(0))
			cached, err := os.ReadFile(reader.catalogFile)
			require.NoError(t, err)
			require.NotContains(t, string(cached), "private-source")
			require.NotContains(t, string(cached), first)
			// Reopening with the recovery identity still verifies signatures
			// before accepting the cached wire in the same archive binding.
			again, err := restart.Catalog(ctx)
			require.NoError(t, err)
			require.Equal(t, revs, again)
			require.Zero(t, b.commits.Swap(0))

			change := putHistoryFile(t, writer, "private-source-0", first, "two")
			_, err = writer.CommitManifest(ctx, change)
			require.NoError(t, err)
			require.Zero(t, b.commits.Swap(0))
			current, err := restart.Catalog(ctx)
			require.NoError(t, err)
			require.Len(t, current, n+1)
			require.Equal(t, int64(1), b.commits.Swap(0))

			require.NoError(t, os.Remove(filepath.Join(root, writer.commitKey(change, 1))))
			_, err = reader.Catalog(ctx)
			require.ErrorContains(t, err, "sequence")
			_, err = writer.CommitManifest(ctx, putHistoryFile(t, writer, "unrelated", "", "three"))
			require.ErrorContains(t, err, "sequence")
		})
	}
}

func TestCatalogCacheRejectsSubstitution(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	writer, reader, _, root := encryptedStore(t)
	b := &countedCatalog{objectBackend: writer.objects, root: root}
	writer.objects, reader.objects = b, b
	reader.UseCatalogCache(t.TempDir())
	m := putHistoryFile(t, writer, "source", "", "body")
	_, err := writer.CommitManifest(ctx, m)
	require.NoError(t, err)
	_, err = reader.Catalog(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(1), b.commits.Swap(0))
	data, err := os.ReadFile(reader.catalogFile)
	require.NoError(t, err)
	data[len(data)-1] ^= 1
	require.NoError(t, os.WriteFile(reader.catalogFile, data, 0o600))
	_, err = reader.Catalog(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(1), b.commits.Swap(0), "recover a damaged cache by rereading the verified object")
	b.unversioned = true
	_, err = reader.Catalog(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(1), b.commits.Swap(0))
	b.unversioned = false

	path := filepath.Join(root, writer.commitKey(m, 1))
	original, err := os.Stat(path)
	require.NoError(t, err)
	wire, err := os.ReadFile(path)
	require.NoError(t, err)
	wire[len(wire)-1] ^= 1
	require.NoError(t, os.WriteFile(path, wire, 0o600))
	require.NoError(t, os.Chtimes(path, original.ModTime(), original.ModTime()))
	_, err = reader.Catalog(ctx)
	require.Error(t, err)
	require.Equal(t, int64(1), b.commits.Swap(0), "same-length revision change must revalidate")
	_, err = writer.CommitManifest(ctx, putHistoryFile(t, writer, "unrelated", "", "other"))
	require.Error(t, err)
	require.Equal(t, int64(1), b.commits.Load())
}

func TestCatalogResumesAfterBudget(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	w, root := historyStore(t)
	const n = 18
	for i := range n {
		_, err := w.CommitManifest(ctx, putHistoryFile(t, w, fmt.Sprintf("source-%d", i), "", "demo"))
		require.NoError(t, err)
	}
	b := &countedCatalog{objectBackend: w.objects, root: root, stopAfter: 8}
	dir := t.TempDir()
	reader := func() *Store {
		r := &Store{objects: b, id: w.id, readOnly: true}
		r.UseCatalogCache(dir)
		return r
	}
	first := reader()
	rows, err := first.Catalog(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Empty(t, rows)
	retained := len(loadCatalog(ctx, first.catalogFile))
	require.Positive(t, retained)
	b.stopAfter = 0
	b.commits.Store(0)
	rows, err = reader().Catalog(ctx)
	require.NoError(t, err)
	require.Len(t, rows, n)
	require.Equal(t, int64(n-retained), b.commits.Load())
}

func TestMissingObjectsProbesThenAuthenticates(t *testing.T) {
	t.Parallel()
	for _, action := range []string{"unchanged", "corrupt", "remove"} {
		t.Run(action, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			w, _, _, root := encryptedStore(t)
			b := &countedCatalog{objectBackend: w.objects, root: root}
			w.objects = b
			m := putHistoryFile(t, w, "one", "", "demo")
			refs := m.Entries[0].Objects
			missing, err := w.MissingObjects(ctx, m.Provider, refs)
			require.NoError(t, err)
			require.Empty(t, missing)
			require.Zero(t, b.payloads.Load())
			path := filepath.Join(root, w.objectKey(refs[0].SHA256))
			switch action {
			case "remove":
				require.NoError(t, os.Remove(path))
			case "corrupt":
				wire, err := os.ReadFile(path)
				require.NoError(t, err)
				wire[len(wire)-1] ^= 1
				require.NoError(t, os.WriteFile(path, wire, 0o600))
			}
			_, err = w.CommitManifest(ctx, m)
			if action == "unchanged" {
				require.NoError(t, err)
				require.Equal(t, int64(1), b.payloads.Load())
				return
			}
			require.Error(t, err)
			require.NoFileExists(t, filepath.Join(root, w.commitKey(m, 1)))
		})
	}
}

func TestPollCatalogReusesOnlyVerifiedAncestors(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	w, reader, recovery, root := encryptedStore(t)
	b := &countedCatalog{objectBackend: w.objects, root: root}
	w.objects, reader.objects, recovery.objects = b, b, b
	var memo PollMemo
	var credentials [sha256.Size]byte
	var parent, lastPath string
	const generations = 12
	for i := range generations {
		m := putHistoryFile(t, w, "source", parent, strconv.Itoa(i))
		receipt, err := w.CommitManifest(ctx, m)
		require.NoError(t, err)
		parent = receipt.Receipt
		lastPath = filepath.Join(root, w.commitKey(m, int64(i+1)))
	}
	b.commits.Store(0)
	poll := func(store *Store, expected int64) {
		t.Helper()
		rows, err := store.PollCatalog(ctx, &memo, credentials)
		require.NoError(t, err)
		require.Len(t, rows, generations)
		require.NotEmpty(t, rows[generations-1].Manifest.Entries)
		require.Equal(t, expected, b.commits.Swap(0))
	}
	poll(reader, generations)
	poll(reader, 1)
	for _, rev := range memo.rows {
		require.Nil(t, rev.Manifest.Entries)
	}
	credentials[0]++
	poll(reader, generations)
	poll(recovery, generations)
	poll(recovery, 1)
	all, err := recovery.Catalog(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, all[0].Manifest.Entries)
	require.Equal(t, int64(generations), b.commits.Swap(0))
	b.unversioned = true
	poll(recovery, generations)
	b.unversioned = false
	require.NoError(t, os.Remove(lastPath))
	_, err = recovery.PollCatalog(ctx, &memo, credentials)
	require.ErrorContains(t, err, "missing a checkpointed generation")
	require.Equal(t, int64(1), b.commits.Load(), "a newly exposed head must be reloaded")
}
