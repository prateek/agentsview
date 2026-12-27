package s3reader

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/parser"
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
	next, err := ReloadProviders(cfg, saved())
	require.NoError(t, err)
	require.Equal(t, cfg.S3Readers, next.S3Readers)
	for _, name := range []string{"s3-reader-scratch", "s3-materialized"} {
		root = filepath.Join(cfg.DataDir, name, "laptop")
		_, err = ReloadProviders(cfg, saved())
		require.ErrorContains(t, err, "overlaps")
	}
}
