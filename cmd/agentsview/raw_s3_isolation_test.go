package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawselection"
)

func TestRawS3CaptureRejectsImportedHomes(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	profile := t.TempDir()
	managed := filepath.Join(profile, "s3-materialized", "laptop", "generation")
	check := func(t *testing.T, dataDir string, agent parser.AgentType, root string) {
		t.Helper()
		cfg := config.Config{DataDir: dataDir, AgentDirs: map[parser.AgentType][]string{agent: {root}}}
		_, err := rawselection.Backfill(ctx, cfg, []string{string(agent)})
		require.ErrorContains(t, err, "managed S3 reader")
		require.NotContains(t, err.Error(), root)
		_, _, err = rawselection.Watch(ctx, cfg, string(agent))
		require.ErrorContains(t, err, "managed S3 reader")
		require.NotContains(t, err.Error(), root)
	}

	// Removing a subscription must not make installed files publishable.
	check(t, profile, parser.AgentClaude, filepath.Join(managed, "projects"))
	check(t, profile, parser.AgentCodex, filepath.Join(managed, "sessions"))
	check(t, profile, parser.AgentClaude, filepath.Join(profile, "s3-reader-scratch"))
	check(t, profile, parser.AgentClaude, profile)
	// A later writer can run under a separate profile with the inherited home.
	check(t, t.TempDir(), parser.AgentClaude, filepath.Join(managed, "projects"))
	root := filepath.Join(profile, "s3-materialized-local")
	cfg := config.Config{DataDir: profile, AgentDirs: map[parser.AgentType][]string{parser.AgentClaude: {root}}}
	_, err := rawselection.Backfill(ctx, cfg, []string{"claude"})
	require.NoError(t, err)

	t.Run("symlink", func(t *testing.T) {
		t.Parallel()
		link := filepath.Join(t.TempDir(), "alias")
		require.NoError(t, os.MkdirAll(managed, 0o700))
		if err := os.Symlink(managed, link); err != nil {
			t.Skipf("symlinks unavailable: %s", err)
		}
		check(t, profile, parser.AgentClaude, filepath.Join(link, "projects"))
		check(t, t.TempDir(), parser.AgentCodex, filepath.Join(link, "sessions"))
	})
}
