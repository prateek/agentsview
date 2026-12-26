package raws3

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/rawsync"
	"go.kenn.io/kit/objectstore/local"
)

func historyStore(t *testing.T) (*Store, string) {
	t.Helper()
	root := t.TempDir()
	objects, err := local.New(root)
	require.NoError(t, err)
	id, err := rawsync.NewAuthIdentity(Prefix, "test-writer")
	require.NoError(t, err)
	return &Store{objects: objects, mode: objects, id: id}, root
}

func putHistoryFile(t *testing.T, s *Store, source, parent, data string) rawsync.Manifest {
	t.Helper()
	ref := rawsync.ObjectRef{SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(data))), Length: int64(len(data))}
	require.NoError(t, s.UploadObject(t.Context(), "claude", ref, strings.NewReader(data)))
	return rawsync.Manifest{
		SchemaVersion: rawsync.ManifestSchemaVersion, Provider: "claude",
		SourceKey: source, ConfiguredRootID: "root-a", ExpectedParentReceipt: parent,
		Kind: rawsync.ManifestSnapshot, CapturedAt: time.Unix(100, 0).UTC(), CaptureID: "capture-a",
		Entries: []rawsync.Entry{{Path: "demo/one.jsonl", Type: "file", Length: ref.Length, Objects: []rawsync.ObjectRef{ref}}},
	}
}

func TestArchiveHistory(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, root := historyStore(t)
	first := putHistoryFile(t, s, "one", "", "first")
	receipt, err := s.CommitManifest(ctx, first)
	require.NoError(t, err)
	retry, err := s.CommitManifest(ctx, first)
	require.NoError(t, err)
	require.Equal(t, receipt.Receipt, retry.Receipt)
	require.False(t, retry.Created)

	next := putHistoryFile(t, s, "one", "", "latest")
	_, err = s.CommitManifest(ctx, next)
	require.ErrorIs(t, err, rawsync.ErrConflict)
	next.ExpectedParentReceipt = receipt.Receipt
	accepted, err := s.CommitManifest(ctx, next)
	require.NoError(t, err)
	require.Equal(t, int64(2), accepted.Generation)
	for id, want := range map[string]string{receipt.ManifestID: "first", "": "latest"} {
		dest := filepath.Join(t.TempDir(), "restore")
		report, err := s.Restore(ctx, dest, id)
		require.NoError(t, err)
		require.True(t, report.Verified)
		_, err = s.Restore(ctx, dest, "")
		require.Error(t, err)
		data, err := os.ReadFile(filepath.Join(dest, "claude", "root-a", "demo", "one.jsonl"))
		require.NoError(t, err)
		require.Equal(t, want, string(data))
	}

	dest := filepath.Join(t.TempDir(), "damaged")
	require.NoError(t, os.Remove(filepath.Join(root, "objects", next.Entries[0].Objects[0].SHA256)))
	_, err = s.Restore(ctx, dest, "")
	require.Error(t, err)
	require.NoDirExists(t, dest)
	require.NoError(t, os.Remove(filepath.Join(root, slot(first, 1))))
	_, err = s.Catalog(ctx)
	require.ErrorContains(t, err, "sequence")
}

func TestSharedCompanion(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, _ := historyStore(t)
	_, err := s.CommitManifest(ctx, putHistoryFile(t, s, "one", "", "shared"))
	require.NoError(t, err)
	second, err := s.CommitManifest(ctx, putHistoryFile(t, s, "two", "", "shared"))
	require.NoError(t, err)
	report, err := s.Restore(ctx, filepath.Join(t.TempDir(), "shared"), "")
	require.NoError(t, err)
	require.Equal(t, 1, report.Files)
	require.Len(t, report.Selections, 2)
	_, err = s.CommitManifest(ctx, putHistoryFile(t, s, "two", second.Receipt, "changed"))
	require.NoError(t, err)
	dest := filepath.Join(t.TempDir(), "conflict")
	_, err = s.Restore(ctx, dest, "")
	require.ErrorContains(t, err, "conflicting")
	require.NoDirExists(t, dest)
}

func TestArchiveRejectsLocalRemoval(t *testing.T) {
	t.Parallel()
	s, _ := historyStore(t)
	_, err := s.CommitManifest(t.Context(), rawsync.Manifest{Kind: rawsync.ManifestTombstone})
	require.ErrorContains(t, err, "local removals")
}

func commitSharedCompanion(t *testing.T, s *Store) (rawsync.CommitResult, rawsync.CommitResult) {
	t.Helper()
	ctx := t.Context()

	// An appended transcript retains its prefix object. A new fork can
	// capture the same bytes as one companion object.
	parent := putHistoryFile(t, s, "parent", "", "prefix")
	first, err := s.CommitManifest(ctx, parent)
	require.NoError(t, err)
	appended := putHistoryFile(t, s, "parent", first.Receipt, "suffix")
	appended.Entries[0].Length += parent.Entries[0].Length
	appended.Entries[0].Objects = append(parent.Entries[0].Objects, appended.Entries[0].Objects...)
	latest, err := s.CommitManifest(ctx, appended)
	require.NoError(t, err)
	fork, err := s.CommitManifest(ctx, putHistoryFile(t, s, "fork", "", "prefixsuffix"))
	require.NoError(t, err)
	return latest, fork
}

func TestSharedCompanionAcrossObjectBoundaries(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, _ := historyStore(t)
	_, fork := commitSharedCompanion(t, s)
	dest := filepath.Join(t.TempDir(), "latest")
	report, err := s.Restore(ctx, dest, "")
	require.NoError(t, err)
	require.Equal(t, 1, report.Files)
	data, err := os.ReadFile(filepath.Join(dest, "claude", "root-a", "demo", "one.jsonl"))
	require.NoError(t, err)
	require.Equal(t, "prefixsuffix", string(data))

	// An equal-length change is still a conflict.
	_, err = s.CommitManifest(ctx, putHistoryFile(t, s, "fork", fork.Receipt, "prefixsuffiX"))
	require.NoError(t, err)
	dest = filepath.Join(t.TempDir(), "conflict")
	_, err = s.Restore(ctx, dest, "")
	require.ErrorContains(t, err, "conflicting shared")
	require.NoDirExists(t, dest)
}
