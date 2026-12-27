package s3reader

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/gofrs/flock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/config"
)

func TestScratchLifetime(t *testing.T) {
	t.Parallel()
	cfg := config.Config{DataDir: t.TempDir()}
	base := scratchDir(cfg)
	interrupted := filepath.Join(base, "agentsview-raw-interrupted")
	unrelated := filepath.Join(base, "unrelated")
	want := errors.New("interrupted")
	err := withScratch(t.Context(), cfg, func(dir string) error {
		require.Equal(t, base, dir)
		entries, err := os.ReadDir(dir)
		require.NoError(t, err)
		assert.Empty(t, entries)
		other := flock.New(base + ".lock")
		acquired, err := other.TryLock()
		require.NoError(t, err)
		assert.False(t, acquired)
		require.NoError(t, other.Close())

		require.NoError(t, os.Mkdir(interrupted, 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(interrupted, "entry"), nil, 0o600))
		require.NoError(t, os.Chmod(interrupted, 0o500))
		require.NoError(t, os.Mkdir(unrelated, 0o700))
		return want
	})
	require.ErrorIs(t, err, want)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, withScratch(ctx, cfg, func(string) error {
		require.FailNow(t, "canceled work ran")
		return nil
	}), context.Canceled)
	require.DirExists(t, interrupted)
	require.NoError(t, withScratch(t.Context(), cfg, func(string) error {
		assert.NoDirExists(t, interrupted)
		assert.DirExists(t, unrelated)
		return nil
	}))
}

func TestScratchRejectsLinks(t *testing.T) {
	t.Parallel()
	for _, suffix := range []string{"", ".lock"} {
		t.Run("scratch"+suffix, func(t *testing.T) {
			t.Parallel()
			cfg := config.Config{DataDir: t.TempDir()}
			target := t.TempDir()
			keep := filepath.Join(target, "agentsview-raw-keep")
			require.NoError(t, os.Mkdir(keep, 0o700))
			if suffix == ".lock" {
				target = filepath.Join(target, "guard")
				require.NoError(t, os.WriteFile(target, nil, 0o600))
			}
			if err := os.Symlink(target, scratchDir(cfg)+suffix); err != nil {
				t.Skipf("symlink unavailable: %v", err)
			}
			require.Error(t, withScratch(t.Context(), cfg, func(string) error {
				require.FailNow(t, "accepted symlink")
				return nil
			}))
			assert.DirExists(t, keep)
		})
	}
}

func TestScratchRejectsSharedDirectory(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("Windows does not enforce Unix permission bits")
	}
	cfg := config.Config{DataDir: t.TempDir()}
	base := scratchDir(cfg)
	keep := filepath.Join(base, "agentsview-raw-keep")
	require.NoError(t, os.MkdirAll(keep, 0o700))
	require.NoError(t, os.Chmod(base, 0o755))
	require.Error(t, withScratch(t.Context(), cfg, func(string) error {
		require.FailNow(t, "accepted shared scratch")
		return nil
	}))
	assert.DirExists(t, keep)
}
