package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawcapture"
	"go.kenn.io/agentsview/internal/rawcheckpoint"
	"go.kenn.io/agentsview/internal/rawsync"
	"go.kenn.io/agentsview/internal/rawtest"
	"go.kenn.io/agentsview/internal/rawupload"
)

func TestRawS3PolicyLogRedactsSource(t *testing.T) {
	t.Parallel()
	wrapped := fmt.Errorf("retrying private-session.jsonl: %w", errS3Policy)
	require.Equal(t, ": "+errS3Policy.Error(), rawSyncErrorSuffix(wrapped))
}

func TestRawS3PolicyConsent(t *testing.T) {
	t.Setenv("AGENTSVIEW_DATA_DIR", t.TempDir())
	for _, op := range []string{"backfill", "s3-watch", "s3-snapshot"} {
		_, err := executeCommand(newRootCommand(), "source", "raw", op, "--s3-bucket", "example-history", "--provider", "claude")
		require.ErrorContains(t, err, "--allow-full-content")
	}
	_, err := executeCommand(newRootCommand(), "source", "raw", "backfill", "--allow-full-content")
	require.ErrorContains(t, err, "requires --s3-bucket")
	for _, cfg := range []config.Config{
		{ArchiveContent: config.ArchiveContentUsage},
		{ArchiveContent: config.ArchiveContentTranscripts},
		{ToolResultImages: config.ToolResultImagesDrop},
		{ResultContentBlockedCategories: []string{"Read"}},
	} {
		require.ErrorContains(t, checkS3Consent(cfg, false), "--allow-full-content")
		require.NoError(t, checkS3Consent(cfg, true))
	}
	require.NoError(t, checkS3Consent(config.Config{ArchiveContent: config.ArchiveContentFull}, false))
}

type policyDestination struct {
	acceptingRawSyncBackfillTransport
	reads, probes int
}

func (*policyDestination) Identity() rawsync.AuthIdentity {
	return rawsync.AuthIdentity{TenantID: "tenant", DeviceID: "device-a"}
}

func (r *policyDestination) CopyObject(context.Context, string, rawsync.ObjectRef, io.Writer) (rawsync.ObjectInfo, error) {
	r.reads++
	return rawsync.ObjectInfo{}, errors.New("storage temporarily unavailable")
}

func (r *policyDestination) MissingObjects(context.Context, parser.AgentType, []rawsync.ObjectRef) ([]rawsync.ObjectRef, error) {
	r.probes++
	return nil, nil
}

func policyPipeline(t *testing.T, data string) (*rawcheckpoint.Store, *rawcapture.Capturer, *rawupload.Uploader, *policyDestination) {
	t.Helper()
	store, err := rawcheckpoint.Open(t.Context(), rawSyncCheckpointPath(data))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, store.Close()) })
	remote := &policyDestination{}
	require.NoError(t, store.SetDevice(t.Context(), remote.Identity().DeviceID))
	c, u := newRawSyncPipeline(store, remote, remote.Identity().DeviceID, true)
	policy := rawS3Policy{dataDir: data, allowFullContent: true, remote: remote}
	policy.bind(store, c, u)
	return store, c, u, remote
}

func capturePolicyClaude(t *testing.T, c *rawcapture.Capturer, root, id string) rawcapture.Result {
	t.Helper()
	provider, ok := parser.NewProvider(parser.AgentClaude, parser.ProviderConfig{Roots: []string{root}})
	require.True(t, ok)
	source, found, err := provider.FindSource(t.Context(), parser.FindSourceRequest{RawSessionID: id})
	require.NoError(t, err)
	require.True(t, found)
	got, err := c.Capture(t.Context(), provider, source)
	require.NoError(t, err)
	return got
}

func addPolicyClaude(t *testing.T, root, id, uuid, kind string) {
	t.Helper()
	dir := filepath.Join(root, "project")
	require.NoError(t, os.MkdirAll(dir, 0o700))
	body := fmt.Sprintf(`{"type":"user","uuid":%q,"parentUuid":null,"sessionKind":%q,"sessionId":%q,"timestamp":"2026-07-06T12:00:00Z","cwd":"/workspace/project","message":{"role":"user","content":"hello"}}
`, uuid, kind, id)
	require.NoError(t, os.WriteFile(filepath.Join(dir, id+".jsonl"), []byte(body), 0o600))
}

func TestRawS3PolicyExcludedSiblingAndIndependentSource(t *testing.T) {
	data, root := t.TempDir(), t.TempDir()
	t.Setenv("AGENTSVIEW_DATA_DIR", data)
	ctx := t.Context()
	archive, err := db.OpenIsolated(ctx, filepath.Join(data, "sessions.db"))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, archive.Close()) })
	const excluded = "00000000-0000-4000-8000-000000000001"
	const active = "00000000-0000-4000-8000-000000000002"
	const separate = "00000000-0000-4000-8000-000000000003"
	require.NoError(t, archive.UpsertSession(ctx, db.Session{ID: excluded, Agent: "claude", Project: "project", Machine: "local"}))
	require.NoError(t, archive.DeleteSession(ctx, excluded))
	require.True(t, archive.IsSessionExcluded(ctx, excluded))
	addPolicyClaude(t, root, excluded, "u", "")
	addPolicyClaude(t, root, active, "u", "bg")
	addPolicyClaude(t, root, separate, "independent", "")
	// A background fork replays the first turn of its sibling, then adds its own.
	forkPath := filepath.Join(root, "project", active+".jsonl")
	f, err := os.OpenFile(forkPath, os.O_APPEND|os.O_WRONLY, 0o600)
	require.NoError(t, err)
	_, err = fmt.Fprintf(f, `{"type":"assistant","uuid":"a1","parentUuid":"u","sessionKind":"bg","sessionId":%q,"timestamp":"2026-07-06T12:00:01Z","message":{"role":"assistant","content":"reply"}}
`, active)
	require.NoError(t, f.Close())
	require.NoError(t, err)
	store, c, u, remote := policyPipeline(t, data)
	for _, id := range []string{excluded, active} {
		got := capturePolicyClaude(t, c, root, id)
		require.Equal(t, rawcapture.StatusRejected, got.Status)
		require.Equal(t, rawcheckpoint.RejectPolicy, got.RejectedBecause)
	}
	status, err := store.ClientStatus(ctx)
	require.NoError(t, err)
	assert.Zero(t, status.PendingGenerations)
	assert.Equal(t, 2, status.RejectedSources)
	require.Equal(t, rawcapture.StatusCaptured, capturePolicyClaude(t, c, root, separate).Status)
	_, found, err := u.UploadNext(ctx)
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, 1, remote.commits)
	assert.Equal(t, 1, remote.probes)
}

func TestRawS3PolicyRechecksQueuedBytesAfterFilterChange(t *testing.T) {
	data, root := t.TempDir(), t.TempDir()
	t.Setenv("AGENTSVIEW_DATA_DIR", data)
	path := rawtest.Claude(t, root)
	store, c, u, remote := policyPipeline(t, data)
	require.Equal(t, rawcapture.StatusCaptured, capturePolicyClaude(t, c, root, rawtest.ClaudeID).Status)
	require.NoError(t, os.Remove(path))
	require.NoError(t, os.WriteFile(filepath.Join(data, "config.toml"), []byte(`sync_include_cwd_prefixes = ["/workspace/pro"]`), 0o600))
	_, found, err := u.UploadNext(t.Context())
	require.ErrorIs(t, err, errS3Policy)
	assert.True(t, found)
	assert.Zero(t, remote.commits)
	assert.Zero(t, remote.probes)
	assert.Zero(t, remote.reads)
	status, err := store.ClientStatus(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 1, status.PendingGenerations)
	assert.Zero(t, status.PermanentFailures)
}

func TestRawS3PolicyOfflineAppendRechecksPriorObjects(t *testing.T) {
	data, root := t.TempDir(), t.TempDir()
	t.Setenv("AGENTSVIEW_DATA_DIR", data)
	require.NoError(t, os.WriteFile(filepath.Join(data, "config.toml"), []byte(`sync_include_cwd_prefixes = ["/workspace"]`), 0o600))
	path := rawtest.Claude(t, root)
	store, c, u, remote := policyPipeline(t, data)
	require.Equal(t, rawcapture.StatusCaptured, capturePolicyClaude(t, c, root, rawtest.ClaudeID).Status)
	_, found, err := u.UploadNext(t.Context())
	require.NoError(t, err)
	require.True(t, found)
	rawtest.AppendClaude(t, path)
	require.Equal(t, rawcapture.StatusCaptured, capturePolicyClaude(t, c, root, rawtest.ClaudeID).Status)
	assert.Zero(t, remote.reads)
	_, found, err = u.UploadNext(t.Context())
	require.Error(t, err)
	assert.True(t, found)
	assert.Equal(t, 1, remote.commits)
	assert.Equal(t, 1, remote.probes)
	assert.Equal(t, 1, remote.reads)
	status, err := store.ClientStatus(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 1, status.PendingGenerations)
	assert.Zero(t, status.PermanentFailures)
}

func TestRawS3PolicyRestartRequiresPreviouslyObservedArchive(t *testing.T) {
	data, root := t.TempDir(), t.TempDir()
	t.Setenv("AGENTSVIEW_DATA_DIR", data)
	path := filepath.Join(data, "sessions.db")
	rawtest.Claude(t, root)
	t.Run("queue before exclusion", func(t *testing.T) {
		ctx := t.Context()
		archive, err := db.OpenIsolated(ctx, path)
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, archive.Close()) })
		require.NoError(t, archive.UpsertSession(ctx, db.Session{ID: rawtest.ClaudeID, Agent: "claude", Project: "project", Machine: "local"}))
		_, c, _, _ := policyPipeline(t, data)
		require.Equal(t, rawcapture.StatusCaptured, capturePolicyClaude(t, c, root, rawtest.ClaudeID).Status)
		require.NoError(t, archive.SoftDeleteSession(ctx, rawtest.ClaudeID))
	})
	require.NoError(t, os.Rename(path, path+".saved"))
	store, _, uploader, remote := policyPipeline(t, data)
	_, found, err := uploader.UploadNext(t.Context())
	require.True(t, found)
	require.ErrorIs(t, err, errS3Policy)
	assert.Zero(t, remote.probes)
	assert.Zero(t, remote.commits)
	assert.NoFileExists(t, path)
	status, err := store.ClientStatus(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 1, status.PendingGenerations)
}
