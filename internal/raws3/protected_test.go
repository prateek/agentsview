package raws3

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/json/v2"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.kenn.io/kit/objectstore"
	"go.kenn.io/kit/safefileio"
)

func verificationDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "private")
	require.NoError(t, safefileio.EnsurePrivateDir(dir))
	return dir
}

func frozenFiles(t *testing.T, root string) (string, map[string]int64) {
	t.Helper()
	dir := verificationDir(t)
	sizes := make(map[string]int64)
	require.NoError(t, filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		rel, err := filepath.Rel(root, path)
		require.NoError(t, err)
		key := filepath.ToSlash(rel)
		if key != modeKey {
			key = encryptedRoot + key
		}
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		sizes[key] = int64(len(data))
		name := filepath.Join(dir, filepath.FromSlash(key))
		require.NoError(t, os.MkdirAll(filepath.Dir(name), 0o700))
		return os.WriteFile(name, data, 0o600)
	}))
	return dir, sizes
}

func TestVerifyProtectionCoversHistoryAndSnapshots(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	w, reader, _, root := encryptedStore(t)
	public, _, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	first := putHistoryFile(t, w, "source", "", "first")
	one, err := w.CommitManifest(ctx, first)
	require.NoError(t, err)
	work := verificationDir(t)
	snapshot := Snapshot{
		ID: strings.Repeat("a", 32), CompletedAt: time.Now(), Consistency: PerSource,
		Providers: []string{"claude"}, Manifests: []string{one.ManifestID},
	}
	require.NoError(t, w.CommitSnapshot(ctx, snapshot, work))
	next := putHistoryFile(t, w, "source", one.Receipt, "second")
	two, err := w.CommitManifest(ctx, next)
	require.NoError(t, err)
	_, err = w.CommitManifest(ctx, putHistoryFile(t, w, "source", two.Receipt, "third"))
	require.NoError(t, err)
	orphan := putHistoryFile(t, w, "uncommitted", "", "pending")
	dir, sizes := frozenFiles(t, root)
	key := filepath.Join(filepath.Dir(w.checkpoint), "reader.json")
	frozen, err := OpenFrozenReader(ctx, w.id.DeviceID, key, w.checkpoint, dir, sizes)
	require.NoError(t, err)
	require.True(t, frozen.ReadOnly())
	delete(sizes, encryptedRoot+w.objectKey(orphan.Entries[0].Objects[0].SHA256))
	signed, err := os.ReadFile(w.checkpoint)
	require.NoError(t, err)
	want := Coverage{Heads: 1, Revisions: 3, Snapshots: 1, CheckpointSHA256: fmt.Sprintf("%x", sha256.Sum256(signed)), Keys: slices.Sorted(maps.Keys(sizes))}
	clear(sizes)
	// A neighboring file must not enter the frozen catalog.
	require.NoError(t, os.WriteFile(filepath.Join(dir, EncryptedPrefix, "commits", "unlisted"), []byte("stray"), 0o600))
	for _, store := range []*Store{reader, frozen} {
		got, err := store.VerifyProtection(ctx, work, public)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	for _, name := range []string{w.objectKey(next.Entries[0].Objects[0].SHA256), snapshotPrefix + snapshot.ID, w.commitKey(first, 1), w.objectKey(first.Entries[0].Objects[0].SHA256)} {
		path := filepath.Join(dir, EncryptedPrefix, name)
		wire, err := os.ReadFile(path)
		require.NoError(t, err)
		damaged := slices.Clone(wire)
		damaged[len(damaged)-1] ^= 1
		require.NoError(t, os.WriteFile(path, damaged, 0o600))
		got, err := frozen.VerifyProtection(ctx, work, public)
		require.Error(t, err)
		require.Empty(t, got)
		require.NoError(t, os.WriteFile(path, wire, 0o600))
	}
	files, err := os.ReadDir(work)
	require.NoError(t, err)
	require.Empty(t, files)
}

func TestFrozenReaderRespectsInventoryAndPrivileges(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	w, _, _, root := encryptedStore(t)
	manifest := putHistoryFile(t, w, "source", "", "first")
	_, err := w.CommitManifest(ctx, manifest)
	require.NoError(t, err)
	dir, sizes := frozenFiles(t, root)
	readerKey := filepath.Join(filepath.Dir(w.checkpoint), "reader.json")
	writerKey := filepath.Join(filepath.Dir(w.checkpoint), "writer.json")
	_, err = OpenFrozenReader(ctx, w.id.DeviceID, writerKey, w.checkpoint, dir, sizes)
	require.ErrorContains(t, err, "reader or recovery")
	for _, bad := range []string{"../secret", encryptedRoot + "../input", encryptedRoot + "snapshots/invalid", Prefix + "/objects/one"} {
		broken := maps.Clone(sizes)
		broken[bad] = 1
		_, err = OpenFrozenReader(ctx, w.id.DeviceID, readerKey, w.checkpoint, dir, broken)
		require.ErrorContains(t, err, "invalid frozen")
	}
	withoutMode := maps.Clone(sizes)
	delete(withoutMode, modeKey)
	_, err = OpenFrozenReader(ctx, w.id.DeviceID, readerKey, w.checkpoint, dir, withoutMode)
	require.ErrorIs(t, err, objectstore.ErrNotFound)
	payload := encryptedRoot + w.objectKey(manifest.Entries[0].Objects[0].SHA256)
	for _, missing := range []bool{true, false} {
		broken := maps.Clone(sizes)
		if missing {
			delete(broken, payload)
		} else {
			broken[payload]++
		}
		reader, err := OpenFrozenReader(ctx, w.id.DeviceID, readerKey, w.checkpoint, dir, broken)
		require.NoError(t, err)
		_, err = reader.Restore(ctx, filepath.Join(t.TempDir(), "dest"), "")
		require.Error(t, err)
	}
}

func TestVerifyProtectionRequiresExactHeads(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	w, reader, _, _ := encryptedStore(t)
	public, _, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	_, err = w.CommitManifest(ctx, putHistoryFile(t, w, "one", "", "shared"))
	require.NoError(t, err)
	_, err = w.CommitManifest(ctx, putHistoryFile(t, w, "two", "", "shared"))
	require.NoError(t, err)
	history, err := reader.Catalog(ctx)
	require.NoError(t, err)
	require.Len(t, history, 2)
	work := verificationDir(t)
	for _, subset := range [][]Revision{nil, history[:1], {history[0], history[0]}, {history[0], history[1], history[1]}} {
		require.NoError(t, w.writeCheckpoint(ctx, subset, false))
		_, err := reader.Catalog(ctx)
		require.NoError(t, err, "the browsing checkpoint only requires included heads to be present")
		_, err = reader.VerifyProtection(ctx, work, public)
		require.ErrorContains(t, err, "signed checkpoint")
	}
	slices.Reverse(history)
	require.NoError(t, w.writeCheckpoint(ctx, history, false))
	coverage, err := reader.VerifyProtection(ctx, work, public)
	require.NoError(t, err)
	require.Equal(t, 2, coverage.Heads)
	require.Len(t, coverage.Keys, 4)
	_, err = reader.VerifyProtection(ctx, work, w.keys.public)
	require.ErrorContains(t, err, "distinct")
	_, err = w.VerifyProtection(ctx, work, public)
	require.ErrorContains(t, err, "reader")
	stale, err := os.ReadFile(w.checkpoint)
	require.NoError(t, err)
	_, err = w.CommitManifest(ctx, putHistoryFile(t, w, history[0].Manifest.SourceKey, history[0].ID, "other"))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(w.checkpoint, stale, 0o600))
	_, err = reader.VerifyProtection(ctx, work, public)
	require.ErrorContains(t, err, "exactly the current heads")
}

func TestVerifyProtectionRejectsUnrecoverableSignedSnapshot(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	w, reader, _, _ := encryptedStore(t)
	public, _, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	first, err := w.CommitManifest(ctx, putHistoryFile(t, w, "one", "", "historical"))
	require.NoError(t, err)
	_, err = w.CommitManifest(ctx, putHistoryFile(t, w, "one", first.Receipt, "shared"))
	require.NoError(t, err)
	second, err := w.CommitManifest(ctx, putHistoryFile(t, w, "two", "", "shared"))
	require.NoError(t, err)
	snapshot := Snapshot{
		ID: strings.Repeat("b", 32), CompletedAt: time.Now(), Consistency: PerSource,
		Providers: []string{"claude"}, Manifests: []string{first.ManifestID, second.ManifestID},
	}
	data, err := json.Marshal(snapshot)
	require.NoError(t, err)
	require.NoError(t, w.writeSnapshotRecord(ctx, snapshotPrefix+snapshot.ID, data))
	work := verificationDir(t)
	_, err = reader.VerifyProtection(ctx, work, public)
	require.ErrorContains(t, err, "conflicting shared")
	files, err := os.ReadDir(work)
	require.NoError(t, err)
	require.Empty(t, files)
}

type checkpointChange struct {
	objectBackend
	change func() error
}

func (b checkpointChange) OpenRange(ctx context.Context, key, revision string, offset, length int64) (io.ReadCloser, error) {
	if strings.HasPrefix(key, "objects/") {
		if err := b.change(); err != nil {
			return nil, err
		}
	}
	return b.objectBackend.OpenRange(ctx, key, revision, offset, length)
}

func TestVerifyProtectionRejectsConcurrentCheckpointChange(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	w, reader, _, _ := encryptedStore(t)
	public, _, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	_, err = w.CommitManifest(ctx, putHistoryFile(t, w, "one", "", "first"))
	require.NoError(t, err)
	reader.objects = checkpointChange{reader.objects, func() error { return w.writeCheckpoint(ctx, nil, false) }}
	got, err := reader.VerifyProtection(ctx, verificationDir(t), public)
	require.ErrorContains(t, err, "checkpoint changed")
	require.Empty(t, got)
}

func TestFrozenListingPagesAreBoundedAndOrdered(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	w, _, _, root := encryptedStore(t)
	m := putHistoryFile(t, w, "one", "", "first")
	_, err := w.CommitManifest(ctx, m)
	require.NoError(t, err)
	dir, sizes := frozenFiles(t, root)
	for n := int64(2); n <= 5; n++ {
		sizes[encryptedRoot+w.commitKey(m, n)] = 1
	}
	key := filepath.Join(filepath.Dir(w.checkpoint), "reader.json")
	reader, err := OpenFrozenReader(ctx, w.id.DeviceID, key, w.checkpoint, dir, sizes)
	require.NoError(t, err)
	var token string
	for i, want := range []int{2, 2, 1} {
		page, err := reader.objects.ListPage(ctx, "commits/", token, 2)
		require.NoError(t, err)
		require.Len(t, page.Objects, want)
		for n, item := range page.Objects {
			require.Equal(t, w.commitKey(m, int64(2*i+n+1)), item.Key)
		}
		token = page.NextToken
		require.Equal(t, i < 2, token != "")
	}
	// The metadata listing succeeds without scanning files. The incomplete
	// stage still cannot produce verified coverage.
	_, err = reader.Catalog(ctx)
	require.ErrorIs(t, err, objectstore.ErrNotFound)
}

func TestRecoveryKeysSelectOnlyRequiredPayloads(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	w, _, _, root := encryptedStore(t)
	initial := putHistoryFile(t, w, "source", "", "first")
	first, err := w.CommitManifest(ctx, initial)
	require.NoError(t, err)
	snapshot := Snapshot{
		ID: strings.Repeat("a", 32), CompletedAt: time.Now(), Consistency: PerSource,
		Providers: []string{"claude"}, Manifests: []string{first.ManifestID},
	}
	require.NoError(t, w.CommitSnapshot(ctx, snapshot, verificationDir(t)))
	current := putHistoryFile(t, w, "source", first.Receipt, "second")
	_, err = w.CommitManifest(ctx, current)
	require.NoError(t, err)
	dir, sizes := frozenFiles(t, root)
	key := filepath.Join(filepath.Dir(w.checkpoint), "recovery.json")
	frozen, err := OpenFrozenReader(ctx, w.id.DeviceID, key, w.checkpoint, dir, sizes)
	require.NoError(t, err)
	oldKey := encryptedRoot + w.objectKey(initial.Entries[0].Objects[0].SHA256)
	newKey := encryptedRoot + w.objectKey(current.Entries[0].Objects[0].SHA256)
	require.NoError(t, os.Remove(filepath.Join(dir, filepath.FromSlash(newKey))))
	for _, tc := range []struct{ manifest, snapshot, want string }{
		{"", "", newKey},
		{first.ManifestID, "", oldKey},
		{"", snapshot.ID, oldKey},
	} {
		keys, err := frozen.RecoveryKeys(ctx, tc.manifest, tc.snapshot)
		require.NoError(t, err)
		require.Equal(t, []string{tc.want}, keys)
	}
	_, err = frozen.RestoreSnapshot(ctx, filepath.Join(t.TempDir(), "snapshot"), snapshot.ID)
	require.NoError(t, err)
	_, err = frozen.RecoveryKeys(ctx, first.ManifestID, snapshot.ID)
	require.Error(t, err)
	_, err = frozen.RecoveryKeys(ctx, "missing", "")
	require.Error(t, err)
	require.NoError(t, os.Remove(filepath.Join(dir, EncryptedPrefix, "snapshots", snapshot.ID)))
	_, err = frozen.RecoveryKeys(ctx, "", snapshot.ID)
	require.Error(t, err)
	_, err = frozen.RecoveryKeys(ctx, first.ManifestID, "")
	require.NoError(t, err)
	_, err = frozen.Restore(ctx, filepath.Join(t.TempDir(), "revision"), first.ManifestID)
	require.NoError(t, err)
	require.NoError(t, w.writeCheckpoint(ctx, nil, false))
	_, err = frozen.RecoveryKeys(ctx, first.ManifestID, "")
	require.ErrorContains(t, err, "exactly the current heads")
}
