package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawselection"
)

func TestRawS3WatchRejectsUnscopedAndUnboundedRuns(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{
		{"s3-watch", "--provider", "claude"},
		{"s3-snapshot", "--s3-bucket", "demo"},
		{"s3-watch", "--s3-bucket", "demo", "--provider", "claude", "--audit-limit", "513"},
		{"s3-watch", "--s3-bucket", "demo", "--provider", "claude", "--interval", "0"},
		{"s3-restore", "dest", "--manifest", "one", "--snapshot", "two"},
	} {
		_, err := executeCommand(newRawSyncCommand(), args...)
		assert.Error(t, err)
	}
}

func TestRawS3WatchSelectsOnlyRequestedProviders(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	codex := filepath.Join(root, "sessions")
	require.NoError(t, os.Mkdir(codex, 0o700))
	cfg := config.Config{AgentDirs: map[parser.AgentType][]string{
		parser.AgentClaude: {t.TempDir()}, parser.AgentCodex: {codex},
	}}
	providers, roots, err := rawselection.Watch(t.Context(), cfg, "claude")
	require.NoError(t, err)
	require.Len(t, providers, 1)
	assert.Equal(t, parser.AgentClaude, providers[0].Definition().Type)
	require.NotEmpty(t, roots)
	for _, root := range roots {
		for _, scope := range root.Scopes {
			assert.Equal(t, "claude", scope.Agent)
		}
	}
}

func TestRawS3SnapshotRequiresConsecutiveMatchingInventories(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		passes [][]string
		want   []string
	}{
		{"reordered", [][]string{{"a", "b"}, {"b", "a"}}, []string{"a", "b"}},
		{"mixed first pass", [][]string{{"a1", "b0"}, {"a1", "b1"}, {"a1", "b1"}}, []string{"a1", "b1"}},
		{"missing member", [][]string{{"a", "b"}, {"a"}, {"a"}}, []string{"a"}},
		{"keeps changing", [][]string{{"a1"}, {"a2"}, {"a3"}}, nil},
		{"nonconsecutive", [][]string{{"a1"}, {"a2"}, {"a1"}}, nil},
		{"empty", [][]string{{}}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			runs := 0
			got, err := stableRawS3Inventory(func(attempt int) ([]string, error) {
				runs++
				require.Equal(t, runs, attempt)
				require.LessOrEqual(t, runs, len(tc.passes))
				return tc.passes[attempt-1], nil
			})
			if tc.want == nil {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tc.want, got)
			assert.Equal(t, len(tc.passes), runs)
		})
	}
}

func TestRawS3EmptyRestoreSelection(t *testing.T) {
	t.Parallel()
	for _, flag := range []string{"--manifest=", "--snapshot="} {
		cmd := newRawS3Read(true)
		cmd.SetArgs([]string{"example", flag})
		require.ErrorContains(t, cmd.ExecuteContext(t.Context()), "cannot be empty")
	}
}
