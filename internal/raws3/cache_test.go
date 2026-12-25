//go:build darwin || linux

package raws3

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type cacheFixture struct {
	LocalCache
	store  *Store
	bucket string
}

func newCacheFixture(t *testing.T) cacheFixture {
	t.Helper()
	s, root := historyStore(t)
	return cacheFixture{LocalCache: LocalCache{
		Directory:   filepath.Join(t.TempDir(), "copies"),
		Destination: "https://example.invalid/synthetic", Reader: s,
	}, store: s, bucket: root}
}

func (f cacheFixture) install(t *testing.T, name string) (id, data, remoteCompanion string) {
	t.Helper()
	main := putHistoryFile(t, f.store, name, "", "transcript-"+name)
	side := putHistoryFile(t, f.store, name, "", "sidecar-"+name).Entries[0]
	side.Path = "demo/side.txt"
	main.Entries = append(main.Entries, side)
	commit, err := f.store.CommitManifest(t.Context(), main)
	require.NoError(t, err)
	id = commit.ManifestID
	report, err := f.Populate(t.Context(), id)
	require.NoError(t, err)
	require.Len(t, report, 1)
	require.Equal(t, "cached", report[0].Action)
	data = filepath.Join(f.Directory, id, "data")
	return id, data, filepath.Join(f.bucket, "objects", side.Objects[0].SHA256)
}

func cacheFile(data, file string) string {
	return filepath.Join(data, "claude", "root-a", "demo", file)
}

func TestCacheEvictRecoversExactHistoricalRevision(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newCacheFixture(t)
	id, data, _ := f.install(t, "one")
	_, err := f.store.CommitManifest(ctx, putHistoryFile(t, f.store, "one", id, "latest"))
	require.NoError(t, err)
	results, err := f.Evict(ctx, id, Retention{OlderThan: time.Hour, Apply: true})
	require.NoError(t, err)
	require.Len(t, results, 1)
	assert.Equal(t, "recent", results[0].Reason)
	results, err = f.Evict(ctx, "", Retention{OlderThan: time.Nanosecond})
	require.NoError(t, err)
	require.Len(t, results, 1)
	assert.Equal(t, "eligible", results[0].Action)
	assert.Positive(t, results[0].Bytes)
	assert.FileExists(t, cacheFile(data, "one.jsonl"))
	results, err = f.Evict(ctx, "", Retention{OlderThan: time.Nanosecond, Apply: true})
	require.NoError(t, err)
	require.Len(t, results, 1)
	assert.Equal(t, "evicted", results[0].Action)
	assert.NoDirExists(t, data)
	assert.FileExists(t, filepath.Join(f.Directory, id, "receipt.json"))
	results, err = f.Evict(ctx, id, Retention{OlderThan: time.Nanosecond, Apply: true})
	require.NoError(t, err)
	require.Len(t, results, 1)
	assert.Equal(t, "absent", results[0].Action)

	_, err = f.Populate(ctx, id)
	require.NoError(t, err)
	got, err := os.ReadFile(cacheFile(data, "one.jsonl"))
	require.NoError(t, err)
	assert.Equal(t, "transcript-one", string(got))
	results, err = f.Evict(ctx, id, Retention{OlderThan: time.Hour, Apply: true})
	require.NoError(t, err)
	require.Len(t, results, 1)
	assert.Equal(t, "recent", results[0].Reason)
}

func TestCacheEvictDefersOnlyAffectedGroups(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newCacheFixture(t)
	pin, kept, _ := f.install(t, "keep")
	good, eligible, _ := f.install(t, "good")
	missing, unavailable, side := f.install(t, "bad")
	changed, modified, _ := f.install(t, "changed")
	// A preview is never a deletion capability.
	_, err := f.Evict(ctx, "", Retention{OlderThan: time.Nanosecond})
	require.NoError(t, err)
	require.NoError(t, os.Remove(side))
	main := cacheFile(modified, "one.jsonl")
	require.NoError(t, os.Chmod(main, 0o600))
	openWriter, err := os.OpenFile(main, os.O_APPEND|os.O_WRONLY, 0)
	require.NoError(t, err)
	t.Cleanup(func() { _ = openWriter.Close() })
	require.NoError(t, os.Chmod(main, 0o400))
	results, err := f.Evict(ctx, "", Retention{OlderThan: time.Nanosecond, Keep: []string{pin}, Apply: true})
	require.Error(t, err)
	require.Len(t, results, 4)
	byID := make(map[string]CacheResult)
	for _, row := range results {
		byID[row.ManifestID] = row
	}
	assert.Equal(t, "pinned", byID[pin].Reason)
	assert.Equal(t, "evicted", byID[good].Action)
	assert.Equal(t, "restore_failed", byID[missing].Reason)
	assert.Equal(t, "local_changed", byID[changed].Reason)
	assert.NoDirExists(t, eligible)
	for _, path := range []string{kept, unavailable, modified} {
		assert.FileExists(t, cacheFile(path, "one.jsonl"))
		assert.FileExists(t, cacheFile(path, "side.txt"))
	}
	_, err = openWriter.WriteString("-last-turn")
	require.NoError(t, err)
	content, err := os.ReadFile(main)
	require.NoError(t, err)
	assert.Equal(t, "transcript-changed-last-turn", string(content))
}

func TestCacheEvictResumesInterruptedStages(t *testing.T) {
	t.Parallel()
	for _, stopped := range []string{"rename", "first unlink", "last unlink"} {
		t.Run(stopped, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			f := newCacheFixture(t)
			id, data, remote := f.install(t, "one")
			staged := filepath.Join(f.Directory, id, "retiring")
			require.NoError(t, os.Rename(data, staged))
			if stopped != "rename" {
				require.NoError(t, os.Remove(cacheFile(staged, "one.jsonl")))
			}
			if stopped == "last unlink" {
				require.NoError(t, os.Remove(cacheFile(staged, "side.txt")))
			}
			// Reopening with no recoverable archive leaves every staged byte.
			require.NoError(t, os.Rename(remote, remote+".missing"))
			policy := Retention{OlderThan: time.Nanosecond, Apply: true}
			_, err := f.Evict(ctx, "", policy)
			require.Error(t, err)
			require.DirExists(t, staged)
			require.NoError(t, os.Rename(remote+".missing", remote))
			results, err := f.Evict(ctx, "", policy)
			require.NoError(t, err)
			require.Len(t, results, 1)
			assert.Equal(t, "evicted", results[0].Action)
			assert.NoDirExists(t, staged)
			assert.NoDirExists(t, data)
			_, err = f.Populate(ctx, id)
			require.NoError(t, err)
			assert.FileExists(t, cacheFile(data, "one.jsonl"))
			assert.FileExists(t, cacheFile(data, "side.txt"))
		})
	}
}

func TestCacheRejectsUnexpectedMembers(t *testing.T) {
	t.Parallel()
	for _, attack := range []string{"hardlink", "symlink", "replacement", "extra file", "extra directory"} {
		t.Run(attack, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			f := newCacheFixture(t)
			id, data, _ := f.install(t, "one")
			side := cacheFile(data, "side.txt")
			outside := filepath.Join(t.TempDir(), "outside")
			switch attack {
			case "hardlink":
				require.NoError(t, os.Link(side, outside))
			case "symlink":
				require.NoError(t, os.Rename(side, outside))
				require.NoError(t, os.Symlink(outside, side))
			case "replacement":
				require.NoError(t, os.Rename(side, outside))
				require.NoError(t, os.WriteFile(side, []byte("sidecar-one"), 0o400))
			case "extra file":
				require.NoError(t, os.WriteFile(cacheFile(data, "extra"), nil, 0o400))
			case "extra directory":
				require.NoError(t, os.Mkdir(cacheFile(data, "extra"), 0o700))
			}
			_, err := f.Evict(ctx, id, Retention{OlderThan: time.Nanosecond, Apply: true})
			require.Error(t, err)
			assert.FileExists(t, side)
			assert.FileExists(t, cacheFile(data, "one.jsonl"))
		})
	}
}

func TestCacheRequiresExclusiveManagedDirectory(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newCacheFixture(t)
	id, data, _ := f.install(t, "one")
	policy := Retention{OlderThan: time.Nanosecond, Apply: true}
	wrong := f.LocalCache
	wrong.Directory = t.TempDir()
	_, err := wrong.Evict(ctx, id, policy)
	require.Error(t, err)
	_, err = wrong.Populate(ctx, id)
	require.Error(t, err)
	wrong = f.LocalCache
	wrong.Destination += "-other"
	_, err = wrong.Evict(ctx, id, policy)
	require.Error(t, err)
	_, err = f.Evict(ctx, id, Retention{Apply: true})
	require.Error(t, err)
	_, err = f.Evict(ctx, id, Retention{OlderThan: time.Nanosecond, Keep: []string{"typo"}, Apply: true})
	require.Error(t, err)
	lock, err := f.lock(ctx, false)
	require.NoError(t, err)
	t.Cleanup(func() { _ = lock.Close() })
	_, err = f.Evict(ctx, id, policy)
	require.ErrorContains(t, err, "busy")
	assert.FileExists(t, cacheFile(data, "one.jsonl"))
}

func TestCacheEvictEncryptedWithRecoveryKey(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	writer, reader, recovery, bucket := encryptedStore(t)
	f := cacheFixture{
		LocalCache: LocalCache{Directory: filepath.Join(t.TempDir(), "copies"), Destination: "https://example.invalid/encrypted", Reader: reader},
		store:      writer, bucket: bucket,
	}
	id, data, _ := f.install(t, "first")
	f.Reader = recovery
	report, err := f.Evict(ctx, id, Retention{OlderThan: time.Nanosecond, Apply: true})
	require.NoError(t, err)
	require.Len(t, report, 1)
	assert.Equal(t, "evicted", report[0].Action)
	assert.NoDirExists(t, data)
	_, err = f.Populate(ctx, id)
	require.NoError(t, err)
	assert.FileExists(t, cacheFile(data, "one.jsonl"))
	assert.FileExists(t, cacheFile(data, "side.txt"))
}
