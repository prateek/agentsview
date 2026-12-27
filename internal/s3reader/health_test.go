package s3reader

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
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

func TestRefreshHealthIsolationAndRecovery(t *testing.T) {
	t.Setenv("TEST_AWS_ACCESS_KEY_ID", "reader")
	t.Setenv("TEST_AWS_SECRET_ACCESS_KEY", "synthetic")
	var denied atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if denied.Load() && r.URL.Path == "/archive-one/agentsview-raw-mode-v1" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = io.WriteString(w, `<ListBucketResult><IsTruncated>false</IsTruncated><KeyCount>0</KeyCount></ListBucketResult>`)
	}))
	t.Cleanup(server.Close)
	src := config.S3Reader{Name: "one", Bucket: "archive-one", Endpoint: server.URL, CredentialsPrefix: "TEST_", AllowPlaintext: true, AllowInsecureHTTP: true}
	other := src
	other.Name, other.Bucket = "two", "archive-two"
	cfg := config.Config{DataDir: t.TempDir(), S3Readers: []config.S3Reader{src, other}}
	ctx := t.Context()
	database, err := db.OpenIsolatedContext(ctx, filepath.Join(cfg.DataDir, "sessions.db"))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, database.Close()) })
	start, err := Health(ctx, cfg, database)
	require.NoError(t, err)
	require.Len(t, start, 2)
	assert.Equal(t, "never", start[0].Status)
	healthy, err := RefreshAll(ctx, cfg, database)
	require.NoError(t, err)
	require.Len(t, healthy, 2)
	assert.Equal(t, "ok", healthy[0].Status)
	assert.False(t, healthy[0].LastVerifiedAt.IsZero())
	denied.Store(true)
	reports, err := RefreshAll(ctx, cfg, database)
	require.Error(t, err)
	require.Len(t, reports, 2)
	assert.Equal(t, "failed", reports[0].Status)
	assert.Equal(t, "open", reports[0].FailureStage)
	assert.Equal(t, "access_denied", reports[0].FailureClass)
	assert.Equal(t, healthy[0].LastVerifiedAt, reports[0].LastVerifiedAt)
	assert.False(t, reports[0].AttemptedAt.IsZero())
	assert.Contains(t, reports[0].Warning(), "one")
	assert.NotContains(t, reports[0].Warning(), server.URL)
	assert.NotContains(t, reports[0].Warning(), "archive-one")
	assert.Empty(t, reports[1].Warning())
	assert.Equal(t, "ok", reports[1].Status)
	saved, err := Health(ctx, cfg, database)
	require.NoError(t, err)
	assert.Equal(t, reports, saved)
	denied.Store(false)
	_, err = RefreshAll(ctx, cfg, database)
	require.NoError(t, err)
	saved, err = Health(ctx, cfg, database)
	require.NoError(t, err)
	require.Len(t, saved, 2)
	assert.Equal(t, "ok", saved[0].Status)
	assert.Empty(t, saved[0].FailureStage)
	assert.Empty(t, saved[0].FailureClass)
}

func TestUnsupportedProviderRetainsRollbackGuard(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	root, dir := t.TempDir(), t.TempDir()
	rawtest.Claude(t, root)
	m, objects := captureInput(t, parser.AgentClaude, root, rawtest.ClaudeID)
	unsupported := m.Manifest
	unsupported.Provider = parser.AgentPi
	other, err := rawsync.ValidateAndCanonicalize(m.Identity, unsupported, rawsync.DefaultManifestLimits())
	require.NoError(t, err)
	revisions := []raws3.Revision{
		{ID: other.ManifestID, Latest: true, Generation: 1, Manifest: other.Manifest},
		{ID: m.ManifestID, Latest: true, Generation: 1, Manifest: m.Manifest},
	}
	store := &fixtureCatalog{identity: m.Identity, capturedObjects: objects, revisions: revisions}
	database, err := db.OpenIsolatedContext(ctx, filepath.Join(dir, "sessions.db"))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, database.Close()) })
	r := reader{cfg: config.Config{DataDir: dir}, name: "laptop", binding: "fixture", store: store, database: database}
	report, err := r.refresh(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, report.Indexed)
	assert.Equal(t, 1, report.Unsupported)
	reads := store.reads
	report, err = r.refresh(ctx)
	require.NoError(t, err)
	assert.Equal(t, 0, report.Failed)
	assert.Equal(t, 1, report.Unchanged)
	assert.Equal(t, 1, report.Unsupported)
	assert.Equal(t, []string{"pi"}, report.UnsupportedProviders)
	assert.Equal(t, reads, store.reads)
	store.revisions = revisions[1:]
	_, err = r.refresh(ctx)
	require.ErrorIs(t, err, db.ErrArchiveSourceConflict)
}

type slowCatalog struct {
	*fixtureCatalog
	blocked   rawsync.ObjectRef
	deadline  time.Time
	interrupt context.CancelFunc
}

func (s *slowCatalog) CopyObject(ctx context.Context, tenant string, ref rawsync.ObjectRef, dst io.Writer) (rawsync.ObjectInfo, error) {
	if ref == s.blocked {
		s.deadline, _ = ctx.Deadline()
		if s.interrupt != nil {
			s.interrupt()
		}
		return rawsync.ObjectInfo{}, context.DeadlineExceeded
	}
	return s.fixtureCatalog.CopyObject(ctx, tenant, ref, dst)
}

func TestStalledSourceDoesNotStarveSibling(t *testing.T) {
	t.Parallel()
	root, dir := t.TempDir(), t.TempDir()
	rawtest.Claude(t, root)
	healthy, objects := captureInput(t, parser.AgentClaude, root, rawtest.ClaudeID)
	codex := filepath.Join(t.TempDir(), "sessions")
	rawtest.CodexTools(t, codex)
	slow, _ := captureInput(t, parser.AgentCodex, codex, rawtest.CodexToolsID)
	revisions := []raws3.Revision{
		{ID: slow.ManifestID, Latest: true, Generation: 1, Manifest: slow.Manifest},
		{ID: healthy.ManifestID, Latest: true, Generation: 1, Manifest: healthy.Manifest},
	}
	store := &slowCatalog{fixtureCatalog: &fixtureCatalog{identity: healthy.Identity, capturedObjects: objects, revisions: revisions}, blocked: slow.Manifest.Entries[0].Objects[0]}
	database, err := db.OpenIsolatedContext(t.Context(), filepath.Join(dir, "sessions.db"))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, database.Close()) })
	r := reader{cfg: config.Config{DataDir: dir}, name: "laptop", binding: "fixture", store: store, database: database}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	t.Cleanup(cancel)
	pass, interrupt := context.WithCancel(ctx)
	t.Cleanup(interrupt)
	store.interrupt = interrupt
	_, err = r.refresh(pass)
	require.ErrorIs(t, err, context.Canceled)
	deadline, _ := ctx.Deadline()
	assert.True(t, store.deadline.Before(deadline), "the first source cannot monopolize the entire pass")
	// Even if this same source consumes a second pass, the cursor moved
	// the healthy head ahead of it.
	next, stop := context.WithCancel(ctx)
	t.Cleanup(stop)
	store.interrupt = stop
	report, err := r.refresh(next)
	require.Error(t, err)
	assert.Equal(t, 1, report.Indexed)
	assert.Equal(t, 1, report.Failed)
	assert.Equal(t, "partial", report.Status)
	assert.Equal(t, "timeout", report.FailureClass)
}
