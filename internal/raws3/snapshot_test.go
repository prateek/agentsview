package raws3

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/rawsync"
)

func TestS3SnapshotPinsOnlyItsExactMembers(t *testing.T) {
	t.Parallel()
	index := Snapshot{
		ID: strings.Repeat("a", 32), CompletedAt: time.Now(), Consistency: PerSource,
		Providers: []string{"claude"}, Manifests: []string{"first", "other"},
	}
	require.NoError(t, index.validate(index.ID))
	require.Error(t, index.validate(strings.Repeat("b", 32)))
	m := rawsync.Manifest{Kind: rawsync.ManifestSnapshot, Provider: "claude", SourceKey: "source"}
	other := m
	other.SourceKey = "other"
	archive := []Revision{{ID: "first", Manifest: m}, {ID: "later", Manifest: m, Latest: true}, {ID: "other", Manifest: other, Latest: true}}
	selected, err := index.selectRevisions(archive)
	require.NoError(t, err)
	assert.Equal(t, []Revision{archive[0], archive[2]}, selected)
	for _, members := range [][]string{{"absent"}, {"first", "later"}, {"other", "other"}} {
		index.Manifests = members
		_, err := index.selectRevisions(archive)
		require.Error(t, err)
	}
	index.Manifests = []string{"other"}
	index.Providers = []string{"codex"}
	_, err = index.selectRevisions(archive)
	require.Error(t, err)
	index.Consistency = "unknown"
	require.Error(t, index.validate(index.ID))
	index.Consistency = APFSSnapshot
	index.Manifests = nil
	require.Error(t, index.validate(index.ID))
}

func TestS3SnapshotPublishesOnlyAfterJointRestore(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	writer, _, reader, _ := encryptedStore(t)
	original := putHistoryFile(t, writer, "one", "", "first")
	first, err := writer.CommitManifest(ctx, original)
	require.NoError(t, err)
	index := Snapshot{
		ID: strings.Repeat("a", 32), CompletedAt: time.Now().UTC(), Consistency: PerSource,
		Providers: []string{"claude"}, Manifests: []string{first.ManifestID},
	}
	scratch := t.TempDir()
	require.NoError(t, writer.CommitSnapshot(ctx, index, scratch))
	next, err := writer.CommitManifest(ctx, putHistoryFile(t, writer, "one", first.Receipt, "later"))
	require.NoError(t, err)
	conflict, err := writer.CommitManifest(ctx, putHistoryFile(t, writer, "two", "", "conflicting shared path"))
	require.NoError(t, err)
	broken := index
	broken.ID = strings.Repeat("b", 32)
	broken.Manifests = []string{next.ManifestID, conflict.ManifestID}
	require.ErrorContains(t, writer.CommitSnapshot(ctx, broken, scratch), "conflicting shared")
	files, err := os.ReadDir(scratch)
	require.NoError(t, err)
	assert.Empty(t, files)
	history, err := reader.Snapshots(ctx)
	require.NoError(t, err)
	require.Equal(t, []Snapshot{index}, history)
	dest := filepath.Join(scratch, "recovered")
	_, err = reader.RestoreSnapshot(ctx, dest, broken.ID)
	require.Error(t, err)
	require.NoDirExists(t, dest)
	report, err := reader.RestoreSnapshot(ctx, dest, index.ID)
	require.NoError(t, err)
	require.Equal(t, index.Manifests, report.Selections)
	data, err := os.ReadFile(filepath.Join(dest, "claude", "root-a", "demo", "one.jsonl"))
	require.NoError(t, err)
	assert.Equal(t, "first", string(data))
}

func TestSnapshotSharedCompanionAcrossObjectBoundaries(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, _ := historyStore(t)
	parent, fork := commitSharedCompanion(t, s)
	index := Snapshot{
		ID: strings.Repeat("d", 32), CompletedAt: time.Now().UTC(), Consistency: PerSource,
		Providers: []string{"claude"}, Manifests: []string{fork.ManifestID, parent.ManifestID},
	}
	scratch := t.TempDir()
	require.NoError(t, s.CommitSnapshot(ctx, index, scratch))
	report, err := s.RestoreSnapshot(ctx, filepath.Join(scratch, "restore"), index.ID)
	require.NoError(t, err)
	require.Equal(t, 1, report.Files)
}
