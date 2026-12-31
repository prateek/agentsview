package nativeevict

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/raws3"
	"golang.org/x/sys/unix"
)

func TestNativeRemovalRestoresAgainOnApply(t *testing.T) {
	t.Parallel()
	path, stage, _ := nativeDetachFixture(t)
	ctx := t.Context()
	c := removalCandidate(path, 5)
	journal := Journal(filepath.Dir(stage))
	require.NoError(t, journal.Prepare(ctx, false))
	reader := &countingReader{content: "first"}
	policy := raws3.Retention{OlderThan: time.Nanosecond}
	scan := func(context.Context, string) ([]Candidate, error) { return []Candidate{c}, nil }
	candidates := []Candidate{c}
	rows, err := run(ctx, reader, journal, policy, "", candidates, scan)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "eligible", rows[0].Action)
	require.FileExists(t, path)
	reader.content = "other"
	rows, err = run(ctx, reader, journal, policy, "", candidates, scan)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "deferred", rows[0].Action)
	require.Equal(t, errNativeChanged.Error(), rows[0].Reason)
	require.FileExists(t, path)

	policy.Apply = true
	reader.offline = true
	_, err = run(ctx, reader, journal, policy, "", candidates, scan)
	require.ErrorContains(t, err, "failed recovery")
	require.FileExists(t, path)
	reader.offline = false
	rows, err = run(ctx, reader, journal, policy, "", candidates, scan)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "deferred", rows[0].Action)
	require.Equal(t, errNativeChanged.Error(), rows[0].Reason)
	require.FileExists(t, path)
	reader.content = "first"
	rows, err = run(ctx, reader, journal, policy, "", candidates, scan)
	require.NoError(t, err)
	require.Equal(t, 5, reader.calls)
	require.Len(t, rows, 1)
	require.Equal(t, "removed", rows[0].Action)
	require.NoFileExists(t, path)
	require.NoFileExists(t, journal.path("intent.json"))
	require.FileExists(t, journal.path(c.Revision.ID+".json"))
}

func TestArchiveRecheckRollsBackStagedOriginal(t *testing.T) {
	t.Parallel()
	path, stage, _ := nativeDetachFixture(t)
	ctx := t.Context()
	c := removalCandidate(path, 5)
	journal := Journal(filepath.Dir(stage))
	require.NoError(t, journal.Prepare(ctx, false))
	reader := &countingReader{
		content: "first",
		check: func(ctx context.Context, _ raws3.Revision) error {
			if _, err := os.Stat(journal.path("original")); err == nil {
				_, bounded := ctx.Deadline()
				require.True(t, bounded)
				return errors.New("checkpoint changed")
			}
			return nil
		},
	}
	policy := raws3.Retention{Apply: true, OlderThan: time.Nanosecond}
	scan := func(context.Context, string) ([]Candidate, error) { return []Candidate{c}, nil }
	rows, err := run(ctx, reader, journal, policy, "", []Candidate{c}, scan)
	require.ErrorIs(t, err, errArchiveChanged)
	require.Len(t, rows, 1)
	require.Equal(t, "deferred", rows[0].Action)
	require.Contains(t, rows[0].Reason, "checkpoint changed")
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "first", string(data))
	require.NoFileExists(t, journal.path("intent.json"))
	require.NoFileExists(t, journal.path("original"))
}

func TestNativeOutageDuringScanDoesNotStage(t *testing.T) {
	t.Parallel()
	path, stage, _ := nativeDetachFixture(t)
	ctx := t.Context()
	c := removalCandidate(path, 5)
	journal := Journal(filepath.Dir(stage))
	require.NoError(t, journal.Prepare(ctx, false))
	var before, after unix.Stat_t
	require.NoError(t, unix.Lstat(path, &before))
	reader := &countingReader{content: "first"}
	outage := errors.New("archive unavailable")
	scan := func(context.Context, string) ([]Candidate, error) {
		reader.check = func(context.Context, raws3.Revision) error { return outage }
		return []Candidate{c}, nil
	}
	policy := raws3.Retention{Apply: true, OlderThan: time.Nanosecond}
	rows, err := run(ctx, reader, journal, policy, "", []Candidate{c}, scan)
	require.ErrorIs(t, err, outage)
	require.Len(t, rows, 1)
	require.Equal(t, "deferred", rows[0].Action)
	require.NoError(t, unix.Lstat(path, &after))
	require.Equal(t, before.Ino, after.Ino)
	require.Equal(t, before.Ctim, after.Ctim)
	entries, err := os.ReadDir(string(journal))
	require.NoError(t, err)
	require.Empty(t, entries)
}

func TestRecentNativeChangeSkipsRecovery(t *testing.T) {
	t.Parallel()
	path, _, _ := nativeDetachFixture(t)
	old := time.Unix(100, 0)
	require.NoError(t, os.Chtimes(path, old, old))
	reader := &countingReader{content: "first"}
	policy := raws3.Retention{OlderThan: time.Hour}
	rows, err := run(t.Context(), reader, "", policy, "", []Candidate{removalCandidate(path, 5)}, nil)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "deferred", rows[0].Action)
	require.Zero(t, reader.calls)
}
