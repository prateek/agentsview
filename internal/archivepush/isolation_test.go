package archivepush

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/dbtest"
	"go.kenn.io/agentsview/internal/parser"
)

func TestS3ReaderRejectsReplicaStartupBeforeLocalIngestion(t *testing.T) {
	t.Parallel()
	d := dbtest.OpenTestDB(t)
	cfg := config.Config{
		DataDir: t.TempDir(), AgentDirs: map[parser.AgentType][]string{
			parser.AgentClaude: {filepath.Join(t.TempDir(), "s3-materialized", "laptop", "rev", "projects")},
		},
	}
	require.ErrorIs(t, CheckReplicaSource(t.Context(), cfg, d), ErrS3Reader)
	cfg.AgentDirs[parser.AgentClaude] = []string{t.TempDir()}
	require.NoError(t, CheckReplicaSource(t.Context(), cfg, d))
}
