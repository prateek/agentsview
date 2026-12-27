package nativeevict

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/raws3"
	"go.kenn.io/agentsview/internal/rawsync"
)

type countingReader struct {
	calls   int
	offline bool
}

func (r *countingReader) RestoreCurrent(ctx context.Context, dest string, rev raws3.Revision) (raws3.Report, error) {
	r.calls++
	if err := ctx.Err(); err != nil {
		return raws3.Report{}, err
	}
	if r.offline {
		return raws3.Report{}, errors.New("offline")
	}
	dir := filepath.Join(dest, "claude", "root")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return raws3.Report{}, err
	}
	if err := os.WriteFile(filepath.Join(dir, "session.jsonl"), []byte("abc"), 0o600); err != nil {
		return raws3.Report{}, err
	}
	return raws3.Report{Verified: true, Files: 1, Selections: []string{rev.ID}}, nil
}

func TestNativeApplyLimitsRecoveriesAndRechecks(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	root := t.TempDir()
	old := time.Unix(100, 0)
	sources := make([]Candidate, maxApplyAttempts+3)
	for i := range sources {
		id := fmt.Sprintf("%064x", i+1)
		path := filepath.Join(root, id+".jsonl")
		require.NoError(t, os.WriteFile(path, []byte("abc"), 0o600))
		require.NoError(t, os.Chtimes(path, old, old))
		sources[i] = Candidate{Path: path, Revision: raws3.Revision{ID: id, Latest: true, Manifest: rawsync.Manifest{
			Provider: "claude", ConfiguredRootID: "root", Entries: []rawsync.Entry{{Path: "session.jsonl", Length: 3}},
		}}}
	}
	sources[0].Reason = "shared dependency"
	policy := raws3.Retention{Apply: true, OlderThan: time.Hour, Keep: []string{sources[1].Revision.ID}}
	reader := &countingReader{}
	scans := 0
	scan := func(_ context.Context, path string) ([]Candidate, error) {
		scans++
		require.Equal(t, sources[scans+1].Path, path)
		// A new dependency appeared while storage was being checked.
		return nil, nil
	}
	last := len(sources) - 1
	rows, err := Run(ctx, reader, "", policy, "", sources, scan)
	require.ErrorContains(t, err, "recovery attempts")
	require.Len(t, rows, len(sources))
	require.Equal(t, maxApplyAttempts, reader.calls)
	require.Equal(t, maxApplyAttempts, scans)
	require.Equal(t, "kept", rows[1].Action)
	require.Equal(t, "source or dependency changed during verification", rows[last-1].Reason)
	require.Equal(t, "deferred", rows[last].Action)
	require.Equal(t, "batch limit reached", rows[last].Reason)
	require.FileExists(t, sources[last].Path)

	// Failures also cost an attempt. A targeted retry can reach a later item
	// even when all the earlier sources are blocked.
	reader = &countingReader{offline: true}
	rows, err = Run(ctx, reader, "", policy, "", sources, scan)
	require.ErrorContains(t, err, "failed recovery")
	require.Equal(t, maxApplyAttempts, reader.calls)
	require.Len(t, rows, len(sources))
	require.Equal(t, "batch limit reached", rows[last].Reason)
	rows, err = Run(ctx, reader, "", policy, sources[last].Revision.ID, sources, scan)
	require.ErrorContains(t, err, "failed recovery")
	require.Len(t, rows, 1)
	require.Equal(t, "independent recovery failed", rows[0].Reason)

	policy.Apply = false
	reader.calls = 0
	rows, err = Run(ctx, reader, "", policy, "", sources, scan)
	require.ErrorContains(t, err, "failed recovery")
	require.Len(t, rows, len(sources))
	require.Equal(t, maxApplyAttempts+1, reader.calls)
	require.Equal(t, "independent recovery failed", rows[last].Reason)
}
