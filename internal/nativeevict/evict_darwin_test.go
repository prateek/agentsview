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
	policy.Apply = true
	reader.offline = true
	_, err = run(ctx, reader, journal, policy, "", candidates, scan)
	require.ErrorContains(t, err, "failed recovery")
	require.FileExists(t, path)
	reader.offline = false
	reader.content = "other"
	rows, err = run(ctx, reader, journal, policy, "", candidates, scan)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "deferred", rows[0].Action)
	require.Equal(t, errNativeChanged.Error(), rows[0].Reason)
	require.FileExists(t, path)
	reader.content = "first"
	rows, err = run(ctx, reader, journal, policy, "", candidates, scan)
	require.NoError(t, err)
	require.Equal(t, 4, reader.calls)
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
