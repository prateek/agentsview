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
	calls        int
	offline      bool
	check        func(context.Context, raws3.Revision) error
	badSelection bool
	content      string
}

func (r *countingReader) CheckRemoval(ctx context.Context, rev raws3.Revision) error {
	if r.check != nil {
		return r.check(ctx, rev)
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
	if r.badSelection {
		rev.ID = "unrelated"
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
		sources[i] = Candidate{Path: path, Revision: raws3.Revision{ID: id, Generation: 1, Latest: true, Manifest: rawsync.Manifest{
			Provider: "claude", ConfiguredRootID: "root", Entries: []rawsync.Entry{{Path: "session.jsonl", Length: 3}},
		}}}
	}
	sources[0].Reason = "shared dependency"
	policy := raws3.Retention{Apply: true, OlderThan: time.Nanosecond, Keep: []string{sources[1].Revision.ID}}
	reader := &countingReader{}
	journal := Journal(filepath.Join(root, "journal"))
	scans := 0
	scan := func(_ context.Context, path string) ([]Candidate, error) {
		scans++
		require.Equal(t, sources[scans+1].Path, path)
		// A new dependency appeared while storage was being checked.
		return nil, nil
	}
	last := len(sources) - 1
	rows, err := run(ctx, reader, journal, policy, "", sources, scan)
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
	reader.offline = true
	reader.calls = 0
	rows, err = run(ctx, reader, journal, policy, "", sources, scan)
	require.ErrorContains(t, err, "failed recovery")
	require.Equal(t, maxApplyAttempts, reader.calls)
	require.Len(t, rows, len(sources))
	require.Equal(t, "batch limit reached", rows[last].Reason)
	rows, err = run(ctx, reader, journal, policy, sources[last].Revision.ID, sources, scan)
	require.ErrorContains(t, err, "failed recovery")
	require.Len(t, rows, 1)
	require.Equal(t, "archive recovery failed", rows[0].Reason)

	policy.Apply = false
	reader.calls = 0
	rows, err = run(ctx, reader, journal, policy, "", sources, scan)
	require.ErrorContains(t, err, "failed recovery")
	require.Len(t, rows, len(sources))
	require.Equal(t, maxApplyAttempts+1, reader.calls)
	require.Equal(t, "archive recovery failed", rows[last].Reason)
}

func removalCandidate(path string, size int64) Candidate {
	return Candidate{Path: path, Revision: raws3.Revision{
		ID: fmt.Sprintf("%064x", 1), Latest: true, Generation: 1,
		Manifest: rawsync.Manifest{
			Provider: "claude", ConfiguredRootID: "root",
			Entries: []rawsync.Entry{{Path: "session.jsonl", Length: size}},
		},
	}}
}

func TestNativeRemovalRequiresReader(t *testing.T) {
	t.Parallel()
	_, err := Run(t.Context(), nil, "", raws3.Retention{OlderThan: time.Hour}, "", nil, nil)
	require.ErrorContains(t, err, "archive reader")
}

func TestNativeRecoveryFailuresPreserveOriginal(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		reader    countingReader
		failCheck int
		preview   bool
		reason    string
	}{
		{name: "before restore", failCheck: 1, reason: "checkpoint changed"},
		{name: "offline", reader: countingReader{offline: true}, reason: "archive recovery failed"},
		{name: "wrong length", reader: countingReader{content: "abcd"}, reason: "archive recovery failed"},
		{name: "wrong selection", reader: countingReader{badSelection: true}, reason: "archive recovery failed"},
		{name: "during preview restore", preview: true, failCheck: 2, reason: "checkpoint changed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			path := filepath.Join(dir, "session.jsonl")
			require.NoError(t, os.WriteFile(path, []byte("abc"), 0o600))
			old := time.Unix(100, 0)
			require.NoError(t, os.Chtimes(path, old, old))
			c := removalCandidate(path, 3)
			journal := Journal(filepath.Join(dir, "journal"))
			checks := 0
			tc.reader.check = func(_ context.Context, rev raws3.Revision) error {
				require.Equal(t, c.Revision.ID, rev.ID)
				checks++
				if checks == tc.failCheck {
					return errors.New("checkpoint changed")
				}
				return nil
			}
			scan := func(context.Context, string) ([]Candidate, error) {
				require.FailNow(t, "unexpected scan after failed archive verification")
				return nil, nil
			}
			policy := raws3.Retention{Apply: !tc.preview, OlderThan: time.Nanosecond}
			rows, err := run(t.Context(), &tc.reader, journal, policy, "", []Candidate{c}, scan)
			require.Error(t, err)
			require.Len(t, rows, 1)
			require.Equal(t, "deferred", rows[0].Action)
			require.Contains(t, rows[0].Reason, tc.reason)
			if tc.failCheck == 1 {
				require.Zero(t, tc.reader.calls)
			} else {
				require.Equal(t, 1, tc.reader.calls)
			}
			require.NoDirExists(t, string(journal))
			b, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, "abc", string(b))
		})
	}
}

func TestMissingNativeFileSkipsRecovery(t *testing.T) {
	t.Parallel()
	c := removalCandidate(filepath.Join(t.TempDir(), "missing.jsonl"), 3)
	reader := &countingReader{}
	policy := raws3.Retention{OlderThan: time.Hour}
	rows, err := run(t.Context(), reader, "", policy, "", []Candidate{c}, nil)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "deferred", rows[0].Action)
	require.Zero(t, reader.calls)
}
