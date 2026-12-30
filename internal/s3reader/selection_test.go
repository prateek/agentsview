package s3reader

import (
	"context"
	"io"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawderive"
	"go.kenn.io/agentsview/internal/raws3"
	"go.kenn.io/agentsview/internal/rawsync"
	"go.kenn.io/agentsview/internal/rawtest"
)

type pruningCatalog struct {
	*fixtureCatalog
	prune func() error
}

func (s *pruningCatalog) CopyObject(ctx context.Context, tenant string, ref rawsync.ObjectRef, w io.Writer) (rawsync.ObjectInfo, error) {
	if s.prune != nil {
		if err := s.prune(); err != nil {
			return rawsync.ObjectInfo{}, err
		}
		s.prune = nil
	}
	return s.fixtureCatalog.CopyObject(ctx, tenant, ref, w)
}

func TestS3SelectionInvalidatedDuringDownload(t *testing.T) {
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
	_, err = r.refresh(ctx)
	require.NoError(t, err)

	id := "laptop~" + rawtest.ClaudeID
	r.store = &pruningCatalog{fixtureCatalog: store, prune: func() error { return database.SoftDeleteSession(ctx, id) }}
	visit := func(rawsync.CanonicalManifest, *rawderive.Materialization) error {
		assert.Fail(t, "installer received a stale selection")
		return nil
	}
	before := store.reads
	err = r.visitRevision(ctx, id, raws3.SourceID(rev.Manifest), rev.ID, visit)
	require.ErrorIs(t, err, db.ErrArchiveSourceConflict)
	require.Greater(t, store.reads, before)
	before = store.reads
	err = r.visitRevision(ctx, id, raws3.SourceID(rev.Manifest), rev.ID, visit)
	require.ErrorIs(t, err, db.ErrArchiveSourceConflict)
	assert.Equal(t, before, store.reads, "a stale selection must fail before the download")
}
