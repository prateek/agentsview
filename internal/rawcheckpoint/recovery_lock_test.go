package rawcheckpoint

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRecoveryLockWithoutCheckpoint(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "checkpoint.db")
	release, err := LockForRecovery(ctx, path)
	require.NoError(t, err)
	require.NoFileExists(t, path)
	_, err = Open(ctx, path)
	require.ErrorIs(t, err, ErrStoreLocked)
	require.NoError(t, release())
	w, err := Open(ctx, path)
	require.NoError(t, err)
	_, err = LockForRecovery(ctx, path)
	require.ErrorIs(t, err, ErrStoreLocked)
	require.NoError(t, w.Close())
	require.NoError(t, os.WriteFile(path, []byte("broken"), 0o600))
	release, err = LockForRecovery(ctx, path)
	require.NoError(t, err)
	require.NoError(t, release())
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "broken", string(data))
}
