package s3reader

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/testutil"
)

func TestS3ReaderRejectsProviderReloadIntoPlaintextTrees(t *testing.T) {
	t.Parallel()
	cfg := config.Config{DataDir: t.TempDir(), S3Readers: []config.S3Reader{{Name: "laptop"}}}
	root := t.TempDir()
	saved := func() config.Config {
		return config.Config{
			DataDir:   cfg.DataDir,
			AgentDirs: map[parser.AgentType][]string{parser.AgentClaude: {root}},
		}
	}
	next, err := ReloadProviders(t.Context(), cfg, saved())
	require.NoError(t, err)
	require.Equal(t, cfg.S3Readers, next.S3Readers)
	for _, name := range []string{"s3-reader-scratch", "s3-materialized"} {
		root = filepath.Join(cfg.DataDir, name, "laptop")
		_, err = ReloadProviders(t.Context(), cfg, saved())
		require.ErrorContains(t, err, "overlaps")
	}
}

func TestIsolationRespectsCancellation(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	cfg := config.Config{DataDir: t.TempDir(), S3Readers: []config.S3Reader{{Name: "laptop"}}}
	require.ErrorIs(t, ValidateRoots(ctx, cfg), context.Canceled)
	require.ErrorIs(t, CheckCaptureRoots(ctx, cfg.DataDir, []string{cfg.DataDir}), context.Canceled)
	_, err := ReloadProviders(ctx, cfg, config.Config{})
	require.ErrorIs(t, err, context.Canceled)
}

func TestCaptureRejectsManagedManifestPaths(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"S3-MATERIALIZED/laptop/rev/a.jsonl", "profile/s3-reader-scratch/tree/a.jsonl"} {
		require.ErrorIs(t, CheckCapturePath(name), errManagedCapture)
	}
	require.NoError(t, CheckCapturePath("another/s3-materialized-backup/a.jsonl"))
}

func TestS3ReaderRejectsInheritedHomesWithoutSubscription(t *testing.T) {
	t.Parallel()
	data := t.TempDir()
	cfg := config.Config{
		DataDir: data, AgentDirs: map[parser.AgentType][]string{
			parser.AgentClaude: {filepath.Join(data, "s3-materialized-backup", "projects")},
			parser.AgentCodex:  {"s3://history/s3-materialized/raw/codex"},
		},
	}
	require.NoError(t, ValidateRoots(t.Context(), cfg))
	for _, name := range managedDirs {
		root := filepath.Join(t.TempDir(), name, "laptop", "revision", "projects")
		cfg.AgentDirs[parser.AgentClaude] = []string{root}
		require.ErrorIs(t, ValidateRoots(t.Context(), cfg), errManagedCapture)
		_, err := ReloadProviders(t.Context(), config.Config{}, cfg)
		require.ErrorIs(t, err, errManagedCapture)
	}
}

func TestS3ReaderRejectsAliasedHomeFromAnotherProfile(t *testing.T) {
	t.Parallel()
	target := filepath.Join(t.TempDir(), "s3-materialized", "laptop", "revision")
	require.NoError(t, os.MkdirAll(target, 0o700))
	link := filepath.Join(t.TempDir(), "codex")
	testutil.RequireSymlinkOrSkip(t, target, link)
	cfg := config.Config{
		DataDir: t.TempDir(), AgentDirs: map[parser.AgentType][]string{
			parser.AgentCodex: {filepath.Join(link, "sessions")},
		},
	}
	require.ErrorIs(t, ValidateRoots(t.Context(), cfg), errManagedCapture)
	cfg.DisabledAgents = []parser.AgentType{parser.AgentCodex}
	require.NoError(t, ValidateRoots(t.Context(), cfg))
}
