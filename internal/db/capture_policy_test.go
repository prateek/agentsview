package db

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCapturePolicyReadsLiveScope(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	archive := testDB(t)
	var policy CapturePolicy
	check := func(want bool, ids ...string) {
		t.Helper()
		got, err := policy.Blocked(ctx, archive.path, ids)
		require.NoError(t, err)
		assert.Equal(t, want, got)
	}
	check(false)
	const id = "claude-capture"
	require.NoError(t, archive.UpsertSession(ctx, Session{ID: id, Agent: "claude", Machine: "local", Project: "test"}))
	require.NoError(t, archive.SoftDeleteSession(ctx, id))
	check(true)
	check(true, id)
	check(false, "independent")
	_, err := archive.RestoreSession(ctx, id)
	require.NoError(t, err)
	check(false, id)
	require.NoError(t, archive.DeleteSession(ctx, id))
	check(true)
	check(true, "independent", id)
	check(false, "independent")
}

func TestCapturePolicyAllowsOnlyFreshMissingArchive(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	name := filepath.Join(t.TempDir(), "sessions.db")
	var policy CapturePolicy
	blocked, err := policy.Blocked(ctx, name, nil)
	require.NoError(t, err)
	assert.False(t, blocked)
	assert.NoFileExists(t, name)
	require.NoError(t, os.WriteFile(name+".failed", []byte("old"), 0o600))
	_, err = policy.Blocked(ctx, name, nil)
	require.Error(t, err)
	require.NoError(t, os.Rename(name+".failed", name))
	_, err = policy.Blocked(ctx, name, nil)
	require.Error(t, err)
	require.NoError(t, os.Remove(name))
	_, err = policy.Blocked(ctx, name, nil)
	require.Error(t, err)
}
