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
	calls    int
	offline  bool
	noMarker bool
	content  string
}

func (r *countingReader) CheckRemovalMode(ctx context.Context) error {
	if r.noMarker {
		return errors.New("marker changed")
	}
	return ctx.Err()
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
	content := r.content
	if content == "" {
		content = "abc"
	}
	if err := os.WriteFile(filepath.Join(dir, "session.jsonl"), []byte(content), 0o600); err != nil {
		return raws3.Report{}, err
	}
	return raws3.Report{Verified: true, Files: 1, Selections: []string{rev.ID}}, nil
}

func testProtection(ctx context.Context, _ raws3.Revision) error { return ctx.Err() }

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
		sources[i] = Candidate{Path: path, Revision: raws3.Revision{ID: id, Generation: 1, Latest: true, Manifest: rawsync.Manifest{
			Provider: "claude", ConfiguredRootID: "root", Entries: []rawsync.Entry{{Path: "session.jsonl", Length: 3}},
		}}}
	}
	sources[0].Reason = "shared dependency"
	policy := raws3.Retention{Apply: true, OlderThan: time.Hour, Keep: []string{sources[1].Revision.ID}}
	reader, replica := &countingReader{}, &countingReader{}
	v := verification{primary: reader, replica: replica, protect: testProtection}
	scans := 0
	scan := func(_ context.Context, path string) ([]Candidate, error) {
		scans++
		require.Equal(t, sources[scans+1].Path, path)
		// A new dependency appeared while storage was being checked.
		return nil, nil
	}
	last := len(sources) - 1
	rows, err := v.run(ctx, "", policy, "", sources, scan)
	require.ErrorContains(t, err, "recovery attempts")
	require.Len(t, rows, len(sources))
	require.Equal(t, maxApplyAttempts, reader.calls)
	require.Equal(t, maxApplyAttempts, replica.calls)
	require.Equal(t, maxApplyAttempts, scans)
	require.Equal(t, "kept", rows[1].Action)
	require.Equal(t, "source or dependency changed during verification", rows[last-1].Reason)
	require.Equal(t, "deferred", rows[last].Action)
	require.Equal(t, "batch limit reached", rows[last].Reason)
	require.FileExists(t, sources[last].Path)

	// Failures also cost an attempt. A targeted retry can reach a later item
	// even when all the earlier sources are blocked.
	reader.offline = true
	reader.calls = 0
	rows, err = v.run(ctx, "", policy, "", sources, scan)
	require.ErrorContains(t, err, "failed recovery")
	require.Equal(t, maxApplyAttempts, reader.calls)
	require.Len(t, rows, len(sources))
	require.Equal(t, "batch limit reached", rows[last].Reason)
	rows, err = v.run(ctx, "", policy, sources[last].Revision.ID, sources, scan)
	require.ErrorContains(t, err, "failed recovery")
	require.Len(t, rows, 1)
	require.Equal(t, "independent recovery failed", rows[0].Reason)

	policy.Apply = false
	reader.calls = 0
	rows, err = v.run(ctx, "", policy, "", sources, scan)
	require.ErrorContains(t, err, "failed recovery")
	require.Len(t, rows, len(sources))
	require.Equal(t, maxApplyAttempts+1, reader.calls)
	require.Equal(t, "independent recovery failed", rows[last].Reason)
}

func replicaCandidate(path string, size int64) Candidate {
	return Candidate{Path: path, Revision: raws3.Revision{
		ID: fmt.Sprintf("%064x", 1), Latest: true, Generation: 1,
		Manifest: rawsync.Manifest{
			Provider: "claude", ConfiguredRootID: "root",
			Entries: []rawsync.Entry{{Path: "session.jsonl", Length: size}},
		},
	}}
}

func TestMissingReplicaBlocksNativeRemoval(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "session.jsonl")
	require.NoError(t, os.WriteFile(path, []byte("abc"), 0o600))
	old := time.Unix(100, 0)
	require.NoError(t, os.Chtimes(path, old, old))
	candidates := []Candidate{replicaCandidate(path, 3)}
	policy := raws3.Retention{OlderThan: time.Hour}
	rows, err := Run(ctx, &raws3.Store{}, nil, Protection{}, "", policy, "", candidates, nil)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "deferred", rows[0].Action)
	require.Contains(t, rows[0].Reason, "replica required")
	policy.Apply = true
	_, err = Run(ctx, &raws3.Store{}, nil, Protection{}, "", policy, "", candidates, nil)
	require.ErrorContains(t, err, "replica required")
	require.FileExists(t, path)
}

func TestNativeReplicaFailuresPreserveOriginal(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name             string
		primary, replica countingReader
		reason           string
	}{
		{name: "expired before restore", reason: "receipt expired"},
		{name: "offline", replica: countingReader{offline: true}, reason: "replica recovery failed"},
		{name: "different bytes", replica: countingReader{content: "xyz"}, reason: "bytes differ"},
		{name: "primary marker removed", primary: countingReader{noMarker: true}, reason: "primary archive marker"},
		{name: "replica marker removed", replica: countingReader{noMarker: true}, reason: "replica archive marker"},
		{name: "expired during rescan", reason: "receipt expired"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			path := filepath.Join(dir, "session.jsonl")
			require.NoError(t, os.WriteFile(path, []byte("abc"), 0o600))
			old := time.Unix(100, 0)
			require.NoError(t, os.Chtimes(path, old, old))
			c := replicaCandidate(path, 3)
			journal := Journal(filepath.Join(dir, "journal"))
			expired := tc.name == "expired before restore"
			v := verification{primary: &tc.primary, replica: &tc.replica, protect: func(_ context.Context, rev raws3.Revision) error {
				require.Equal(t, c.Revision.ID, rev.ID)
				if expired {
					return errors.New("receipt expired")
				}
				return nil
			}}
			scan := func(context.Context, string) ([]Candidate, error) {
				require.Equal(t, "expired during rescan", tc.name)
				expired = true
				return []Candidate{c}, nil
			}
			policy := raws3.Retention{Apply: true, OlderThan: time.Hour}
			rows, err := v.run(t.Context(), journal, policy, "", []Candidate{c}, scan)
			require.Error(t, err)
			require.Len(t, rows, 1)
			require.Equal(t, "deferred", rows[0].Action)
			require.Contains(t, rows[0].Reason, tc.reason)
			if tc.name == "expired before restore" {
				require.Zero(t, tc.primary.calls)
				require.Zero(t, tc.replica.calls)
			}
			require.NoDirExists(t, string(journal))
			b, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, "abc", string(b))
		})
	}
}
