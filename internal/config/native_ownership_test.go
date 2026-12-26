package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/parser"
)

func TestOwnsNativeTranscript(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	project := filepath.Join(root, "project")
	require.NoError(t, os.Mkdir(project, 0o700))
	path := filepath.Join(project, "test.jsonl")
	labels := map[string]string{root: "writer"}
	cfg := Config{InstallationID: "writer", LocalMachineName: "peer", SourceMachines: map[parser.AgentType]map[string]string{parser.AgentClaude: labels}}
	require.True(t, cfg.OwnsNativeTranscript(parser.AgentClaude, path))
	labels[project] = "peer"
	require.False(t, cfg.OwnsNativeTranscript(parser.AgentClaude, path))
	labels[project] = "writer"
	labels[root] = "peer"
	require.True(t, cfg.OwnsNativeTranscript(parser.AgentClaude, path))
	alias := filepath.Join(root, "PROJECT")
	if _, err := os.Stat(alias); err != nil {
		if err := os.Symlink(project, alias); err != nil {
			t.Skipf("directory aliases unavailable: %v", err)
		}
	}
	labels[alias] = "peer"
	require.False(t, cfg.OwnsNativeTranscript(parser.AgentClaude, path))
	delete(labels, project)
	labels[root] = "writer"
	require.False(t, cfg.OwnsNativeTranscript(parser.AgentClaude, path))
}
