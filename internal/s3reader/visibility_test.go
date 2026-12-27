package s3reader

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/raws3"
	"go.kenn.io/agentsview/internal/rawtest"
)

func TestS3ReaderHiddenSourceSettlesUntilRestore(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	root, dir := t.TempDir(), t.TempDir()
	rawtest.Claude(t, root)
	original, objects := captureInput(t, parser.AgentClaude, root, rawtest.ClaudeID)
	rev := raws3.Revision{ID: original.ManifestID, Generation: 1, Latest: true, Manifest: original.Manifest}
	store := &fixtureCatalog{capturedObjects: objects, identity: original.Identity, revisions: []raws3.Revision{rev}}
	database, err := db.OpenIsolatedContext(ctx, filepath.Join(dir, "sessions.db"))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, database.Close()) })
	r := reader{cfg: config.Config{DataDir: dir}, name: "laptop", binding: "bucket", store: store, database: database}
	id := "laptop~" + rawtest.ClaudeID
	checkRefresh := func(indexed, unchanged int) {
		t.Helper()
		before := store.reads
		report, err := r.refresh(ctx)
		require.NoError(t, err)
		require.Equal(t, indexed, report.Indexed)
		require.Equal(t, unchanged, report.Unchanged)
		if unchanged == 1 {
			require.Equal(t, before, store.reads)
		}
	}
	checkRefresh(1, 0)
	require.NoError(t, database.SoftDeleteSession(ctx, id))
	r.cfg.ResultContentBlockedCategories = []string{"bash"}
	checkRefresh(1, 0)
	checkRefresh(0, 1)
	require.True(t, database.IsSessionTrashed(ctx, id))
	_, err = database.RestoreSession(ctx, id)
	require.NoError(t, err)
	checkRefresh(1, 0)
	checkRefresh(0, 1)
	require.False(t, database.IsSessionTrashed(ctx, id))
	require.NoError(t, database.DeleteSession(ctx, id))
	r.cfg.ResultContentBlockedCategories = nil
	checkRefresh(1, 0)
	checkRefresh(0, 1)
	require.True(t, database.IsSessionExcluded(ctx, id))
	s, err := database.GetSessionFull(ctx, id)
	require.NoError(t, err)
	assert.Nil(t, s)
}
