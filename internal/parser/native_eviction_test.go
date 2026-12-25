package parser

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNativeEvictionDependency(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		agent AgentType
		line  string
		fork  bool
	}{
		{"claude", AgentClaude, `{}`, false},
		{"recorded missing ancestor", AgentClaude, `{"type":"derived-from","v":1,"sessions":[{"via":"fork","id":"missing"}]}`, true},
		{"background", AgentClaude, `{"sessionKind":"bg","uuid":"entry"}`, true},
		{"codex", AgentCodex, `{"type":"session_meta","payload":{"id":"one"}}`, false},
		{"replay", AgentCodex, `{"type":"session_meta","payload":{"id":"one","forked_from_id":"missing"}}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "session.jsonl")
			require.NoError(t, os.WriteFile(path, []byte(tc.line+"\n"), 0600))
			found, err := NativeEvictionDependency(t.Context(), tc.agent, path)
			require.NoError(t, err)
			require.Equal(t, tc.fork, found)
		})
	}
}

func TestNativeEvictionDependencyUnreadable(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, agent := range []AgentType{AgentClaude, AgentCodex} {
		for _, path := range []string{dir, filepath.Join(dir, "missing.jsonl")} {
			_, err := NativeEvictionDependency(t.Context(), agent, path)
			require.Error(t, err)
			_, err = NativeEvictionDependency(ctx, agent, path)
			require.ErrorIs(t, err, context.Canceled)
		}
	}
	// The best-effort parser continues to ignore unavailable lineage.
	_, found := CodexReplayParentID(dir)
	require.False(t, found)
}
