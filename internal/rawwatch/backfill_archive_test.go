package rawwatch

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawcapture"
	"go.kenn.io/agentsview/internal/rawcheckpoint"
	"go.kenn.io/agentsview/internal/rawsync"
	"go.kenn.io/agentsview/internal/rawupload"
)

func TestBackfillArchiveBlocksOnlyAffectedWork(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                             string
		cause                            error
		class                            rawcheckpoint.GenerationFailureClass
		attempts, captured, acknowledged int64
	}{
		{"divergent parent", rawsync.ErrParentConflict, rawcheckpoint.GenerationFailureParentReceiptConflict, 2, 2, 1},
		{"catalog full", rawsync.ErrCatalogFull, rawcheckpoint.GenerationFailureCatalogFull, 1, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			root := t.TempDir()
			for _, name := range []string{"a.jsonl", "b.jsonl"} {
				require.NoError(t, os.WriteFile(filepath.Join(root, name), []byte(name), 0o600))
			}
			store, spec := backfillFixture(t, root)
			options := BackfillOptions{Spec: spec, Providers: []parser.Provider{newAuditProvider(root)}, BatchSize: 1}
			transport := &recordingRawUploadTransport{commitErrs: []error{fmt.Errorf("commit: %w", tc.cause)}}
			for range 2 {
				p, err := RunBackfill(t.Context(), store, rawcapture.New(store), rawupload.New(store, transport, spec.DeviceID), options)
				require.ErrorIs(t, err, rawcheckpoint.ErrBackfillIncomplete)
				require.False(t, p.Complete)
				require.Equal(t, tc.captured, p.Captured)
				require.Equal(t, tc.acknowledged, p.Acknowledged)
				require.Equal(t, int64(1), p.Pending)
				require.Equal(t, map[string]int64{string(tc.class): 1}, p.Failures)
				require.Equal(t, tc.attempts, int64(transport.commits))
			}
			status, err := store.ClientStatus(t.Context())
			require.NoError(t, err)
			require.Nil(t, status.RetryAt)
			require.Equal(t, 1, status.UploadFailures[tc.class])
			require.Equal(t, 1, status.PermanentFailures)
			require.Positive(t, status.PendingObjectBytes)
			require.Equal(t, 1, status.PendingGenerations)
		})
	}
}

func TestBackfillFreshReceiptsExcludePredecessors(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	path := filepath.Join(root, "source.jsonl")
	require.NoError(t, os.WriteFile(path, []byte("one"), 0o600))
	store, spec := backfillFixture(t, root)
	capturer := rawcapture.New(store)
	provider := newAuditProvider(root)
	_, err := store.BeginBackfill(t.Context(), spec)
	require.NoError(t, err)
	_, err = capturer.Capture(t.Context(), provider, parser.SourceRef{Provider: parser.AgentClaude, Key: "source.jsonl", DisplayPath: path})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, []byte("one and two"), 0o600))
	transport := newBackfillCustody(t)
	p, err := RunBackfill(t.Context(), store, capturer, rawupload.New(store, transport, spec.DeviceID), BackfillOptions{Spec: spec, Providers: []parser.Provider{provider}, BatchSize: 1})
	require.NoError(t, err)
	require.Equal(t, int64(1), p.Acknowledged)
	require.Len(t, transport.metadata.commits, 2)
	ids := map[string]struct{}{}
	for id := range transport.metadata.commits {
		ids[id] = struct{}{}
	}
	fresh, err := store.FreshBackfillReceipts(t.Context(), spec.RunID, ids)
	require.NoError(t, err)
	require.Equal(t, int64(1), fresh)
	fresh, err = store.FreshBackfillReceipts(t.Context(), spec.RunID, nil)
	require.NoError(t, err)
	require.Zero(t, fresh)
}
