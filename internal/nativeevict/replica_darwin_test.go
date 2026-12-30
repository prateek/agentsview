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

func TestNativeRemovalRestoresBothCopiesAgainOnApply(t *testing.T) {
	t.Parallel()
	path, stage, _ := nativeDetachFixture(t)
	ctx := t.Context()
	c := replicaCandidate(path, 5)
	journal := Journal(filepath.Dir(stage))
	require.NoError(t, journal.Prepare(ctx, false))
	primary := &countingReader{content: "first"}
	replica := &countingReader{content: "first"}
	v := verification{primary: primary, replica: replica, protect: testProtection}
	policy := raws3.Retention{OlderThan: time.Nanosecond}
	scan := func(context.Context, string) ([]Candidate, error) { return []Candidate{c}, nil }
	candidates := []Candidate{c}
	rows, err := v.run(ctx, journal, policy, "", candidates, scan)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, "eligible", rows[0].Action)
	require.FileExists(t, path)
	policy.Apply = true
	replica.offline = true
	_, err = v.run(ctx, journal, policy, "", candidates, scan)
	require.ErrorContains(t, err, "failed recovery")
	require.FileExists(t, path)
	replica.offline = false
	rows, err = v.run(ctx, journal, policy, "", candidates, scan)
	require.NoError(t, err)
	require.Equal(t, 3, primary.calls)
	require.Equal(t, 3, replica.calls)
	require.Len(t, rows, 1)
	require.Equal(t, "removed", rows[0].Action)
	require.NoFileExists(t, path)
	require.NoFileExists(t, journal.path("intent.json"))
	require.FileExists(t, journal.path(c.Revision.ID+".json"))
}

func TestExpiredReceiptRollsBackStagedOriginal(t *testing.T) {
	t.Parallel()
	path, stage, _ := nativeDetachFixture(t)
	ctx := t.Context()
	c := replicaCandidate(path, 5)
	journal := Journal(filepath.Dir(stage))
	require.NoError(t, journal.Prepare(ctx, false))
	v := verification{
		primary: &countingReader{content: "first"},
		replica: &countingReader{content: "first"},
		protect: func(_ context.Context, _ raws3.Revision) error {
			if _, err := os.Stat(journal.path("original")); err == nil {
				return errors.New("receipt expired")
			}
			return nil
		},
	}
	policy := raws3.Retention{Apply: true, OlderThan: time.Nanosecond}
	scan := func(context.Context, string) ([]Candidate, error) { return []Candidate{c}, nil }
	rows, err := v.run(ctx, journal, policy, "", []Candidate{c}, scan)
	require.ErrorIs(t, err, errProtectionChanged)
	require.Len(t, rows, 1)
	require.Equal(t, "deferred", rows[0].Action)
	require.Contains(t, rows[0].Reason, "receipt expired")
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "first", string(data))
	require.NoFileExists(t, journal.path("intent.json"))
	require.NoFileExists(t, journal.path("original"))
}
