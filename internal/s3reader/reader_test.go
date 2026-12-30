package s3reader

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/raws3"
	"go.kenn.io/agentsview/internal/rawsync"
	"go.kenn.io/agentsview/internal/rawtest"
)

type fixtureCatalog struct {
	capturedObjects
	identity  rawsync.AuthIdentity
	revisions []raws3.Revision
	missing   bool
	reads     int
}

func (s *fixtureCatalog) Identity() rawsync.AuthIdentity { return s.identity }

func (s *fixtureCatalog) Catalog(ctx context.Context) ([]raws3.Revision, error) {
	return s.revisions, ctx.Err()
}

func (s *fixtureCatalog) CopyObject(ctx context.Context, tenant string, ref rawsync.ObjectRef, w io.Writer) (rawsync.ObjectInfo, error) {
	s.reads++
	if s.missing {
		return rawsync.ObjectInfo{}, errors.New("offline fixture")
	}
	return s.capturedObjects.CopyObject(ctx, tenant, ref, w)
}

func TestFollowVerifiedRevisions(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	root, dir := t.TempDir(), t.TempDir()
	rawtest.Claude(t, root)
	original, objects := captureInput(t, parser.AgentClaude, root, rawtest.ClaudeID)
	first := raws3.Revision{ID: original.ManifestID, Generation: 1, Latest: true, Manifest: original.Manifest}
	store := &fixtureCatalog{capturedObjects: objects, identity: original.Identity, revisions: []raws3.Revision{first}}
	database, err := db.OpenIsolatedContext(ctx, filepath.Join(dir, "sessions.db"))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, database.Close()) })
	reader := reader{cfg: config.Config{DataDir: dir}, name: "laptop", binding: "test-binding", store: store, database: database}
	report, err := reader.refresh(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, report.Indexed)
	id := "laptop~" + rawtest.ClaudeID
	check := func(revision string, n int) {
		t.Helper()
		s, err := database.GetSessionFull(ctx, id)
		require.NoError(t, err)
		require.NotNil(t, s)
		require.NotNil(t, s.FilePath)
		assert.Equal(t, "s3-archive://laptop/"+raws3.SourceID(original.Manifest)+"/"+revision, *s.FilePath)
		messages, err := database.GetAllMessages(ctx, id)
		require.NoError(t, err)
		assert.Len(t, messages, n)
	}
	check(first.ID, 3)
	reads := store.reads
	require.Positive(t, reads)
	report, err = reader.refresh(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, report.Unchanged)
	assert.Equal(t, reads, store.reads, "unchanged heads must not download session objects")

	path := rawtest.Claude(t, root)
	rawtest.AppendClaude(t, path)
	next, nextObjects := captureInput(t, parser.AgentClaude, root, rawtest.ClaudeID)
	m := next.Manifest
	m.ExpectedParentReceipt = first.ID
	m.ConfiguredRootID = first.Manifest.ConfiguredRootID
	next, err = rawsync.ValidateAndCanonicalize(original.Identity, m, rawsync.DefaultManifestLimits())
	require.NoError(t, err)
	second := raws3.Revision{ID: next.ManifestID, Manifest: m, Generation: 2, Latest: true}
	store.revisions[0].Latest = false
	store.revisions = append(store.revisions, second)
	store.capturedObjects = nextObjects
	store.missing = true
	report, err = reader.refresh(ctx)
	require.ErrorContains(t, err, "offline fixture")
	assert.Equal(t, 1, report.Failed)
	check(first.ID, 3)
	states, err := database.S3ReaderProgress(ctx, reader.name)
	require.NoError(t, err)
	state := states[raws3.SourceID(m)]
	assert.Equal(t, second.ID, state.Observed.ID)
	assert.Equal(t, first.ID, state.Indexed)
	history := store.revisions
	store.revisions = []raws3.Revision{first}
	_, err = reader.refresh(ctx)
	require.ErrorIs(t, err, db.ErrArchiveSourceConflict)
	store.revisions = history
	store.missing = false
	report, err = reader.refresh(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, report.Indexed)
	check(second.ID, 5)
	reader.cfg.ResultContentBlockedCategories = []string{"command"}
	report, err = reader.refresh(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, report.Indexed, "policy changes invalidate completed parses")
	// A complete shorter revision must replace the previous message set.
	compact := original.Manifest
	compact.ExpectedParentReceipt = second.ID
	third, err := rawsync.ValidateAndCanonicalize(original.Identity, compact, rawsync.DefaultManifestLimits())
	require.NoError(t, err)
	store.revisions[1].Latest = false
	store.revisions = append(store.revisions, raws3.Revision{ID: third.ManifestID, Manifest: third.Manifest, Generation: 3, Latest: true})
	store.capturedObjects = objects
	report, err = reader.refresh(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, report.Indexed)
	check(third.ManifestID, 3)
	entries, err := os.ReadDir(filepath.Join(dir, "s3-reader-scratch"))
	require.NoError(t, err)
	assert.Empty(t, entries)
}

func TestS3RefreshCancelsStalledReader(t *testing.T) {
	// A request that never sends the response headers must not pin
	// the scheduler. Bound the wait even if the server ignores cancellation.
	t.Setenv("TEST_AWS_ACCESS_KEY_ID", "reader")
	t.Setenv("TEST_AWS_SECRET_ACCESS_KEY", "synthetic")
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	t.Cleanup(endpoint.Close)
	t.Cleanup(func() { close(release) })
	cfg := config.S3Reader{Name: "laptop", Bucket: "archive-demo", Endpoint: endpoint.URL, CredentialsPrefix: "TEST_", AllowPlaintext: true, AllowInsecureHTTP: true}
	dir := t.TempDir()
	database, err := db.OpenIsolatedContext(t.Context(), filepath.Join(dir, "sessions.db"))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, database.Close()) })
	report, err := refreshWithin(t.Context(), config.Config{DataDir: dir}, cfg, database, nil, time.Second, nil)
	assert.Equal(t, "timeout", report.FailureClass)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Len(t, started, 1)
}
