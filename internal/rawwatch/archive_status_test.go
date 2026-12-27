package rawwatch

import (
	"encoding/json/v2"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawcapture"
	"go.kenn.io/agentsview/internal/rawcheckpoint"
	"go.kenn.io/agentsview/internal/rawsync"
	"go.kenn.io/agentsview/internal/rawupload"
)

func TestArchiveWatchRejectionSurvivesRestartUntilSameSourceRecovers(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	checkpoint := filepath.Join(t.TempDir(), "checkpoint.db")
	root := t.TempDir()
	name := "sensitive-name.jsonl"
	path := filepath.Join(root, name)
	run := func() rawcheckpoint.ClientStatus {
		t.Helper()
		store, err := rawcheckpoint.Open(ctx, checkpoint)
		require.NoError(t, err)
		defer store.Close()
		capturer := rawcapture.New(store)
		capturer.MaxSourceBytes = 8
		auditor := NewArchiveAuditor(store, capturer, 16)
		defer auditor.Close()
		worker := NewWorker([]parser.Provider{newAuditProvider(root)}, capturer, auditor, nil)
		require.NoError(t, worker.AuditAll(ctx))
		status, err := store.ClientStatus(ctx)
		require.NoError(t, err)
		return status
	}

	require.NoError(t, os.WriteFile(path, []byte("before"), 0o600))
	status := run()
	require.Len(t, status.Coverage, 1)
	require.Equal(t, rawcheckpoint.CoverageComplete, status.Coverage[0].State)
	require.Len(t, status.Sources, 1)
	id := status.Sources[0].SourceID

	assertGap := func(status rawcheckpoint.ClientStatus) {
		t.Helper()
		require.Len(t, status.Coverage, 1)
		assert.Equal(t, rawcheckpoint.CoverageDegraded, status.Coverage[0].State)
		assert.Equal(t, 1, status.RejectedSources)
		require.Len(t, status.Rejections, 1)
		assert.Equal(t, rawcheckpoint.RejectSourceSize, status.Rejections[0].Reason)
		assert.Equal(t, id, status.Rejections[0].SourceID)
		encoded, err := json.Marshal(status)
		require.NoError(t, err)
		assert.NotContains(t, string(encoded), name)
	}
	require.NoError(t, os.WriteFile(path, []byte("too large"), 0o600))
	assertGap(run())

	require.NoError(t, os.Remove(path))
	require.NoError(t, os.WriteFile(filepath.Join(root, "healthy.jsonl"), []byte("ok"), 0o600))
	assertGap(run())

	require.NoError(t, os.WriteFile(path, []byte("before"), 0o600))
	status = run()
	assert.Zero(t, status.RejectedSources)
	assert.Empty(t, status.Rejections)
	require.Len(t, status.Coverage, 1)
	assert.Equal(t, rawcheckpoint.CoverageComplete, status.Coverage[0].State)
}

type archiveUnavailableError struct{}

func (archiveUnavailableError) Error() string       { return "secret backend message" }
func (archiveUnavailableError) HTTPStatusCode() int { return 503 }

func TestArchiveUploadErrorsAreActionableAndRedacted(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		err      error
		contains string
	}{
		{errors.Join(rawupload.ErrPermanentFailure, rawsync.ErrParentConflict), "reconcile history"},
		{rawsync.ErrCatalogFull, "rotate"},
		{rawupload.ErrAuthorization, "credentials"},
		{archiveUnavailableError{}, "HTTP 503"},
	} {
		got := ClassifyError(errors.Join(tc.err, errors.New("secret")))
		assert.Contains(t, got, tc.contains)
		assert.NotContains(t, got, "secret")
	}
}
