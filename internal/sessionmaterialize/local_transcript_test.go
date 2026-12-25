package sessionmaterialize

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/parser"
)

func TestLocalTranscript(t *testing.T) {
	const id = "12243aae-de75-404d-8cd7-181939a2c2e7"
	root := t.TempDir()
	cfg := config.Config{AgentDirs: map[parser.AgentType][]string{parser.AgentClaude: {root}}}
	original := filepath.Join(root, "project", id+".jsonl")
	require.NoError(t, os.Mkdir(filepath.Dir(original), 0700))
	payload := []byte(`{"type":"user","sessionId":"` + id + `","message":{"content":"original"}}` + "\n")
	hash := fmt.Sprintf("%x", sha256.Sum256(payload))
	require.NoError(t, os.WriteFile(original, payload, 0600))
	s := db.Session{ID: id, Agent: "claude", Machine: "local", FilePath: &original}
	name, data, err := LocalTranscript(t.Context(), cfg, &s, hash)
	require.NoError(t, err)
	assert.Equal(t, "project/"+id+".jsonl", name)
	assert.Equal(t, payload, data)

	_, _, err = LocalTranscript(t.Context(), cfg, &s, "stale")
	require.ErrorContains(t, err, "indexed")
	remote := s
	remote.Machine = "other"
	_, _, err = LocalTranscript(t.Context(), cfg, &remote, hash)
	require.Error(t, err)
	outside := s
	outside.FilePath = new(filepath.Join(t.TempDir(), id+".jsonl"))
	_, _, err = LocalTranscript(t.Context(), cfg, &outside, hash)
	require.ErrorContains(t, err, "outside")
	mixed := append(payload, []byte(`{"type":"assistant","sessionId":"another","message":{"content":"other"}}`+"\n")...)
	require.ErrorContains(t, checkClaudePublication(t.Context(), mixed, id), "one session ID")
	require.NoError(t, os.Mkdir(filepath.Join(root, "project", id), 0700))
	_, _, err = LocalTranscript(t.Context(), cfg, &s, hash)
	require.ErrorContains(t, err, "companion")
}

func TestLocalTranscriptRejectsLinks(t *testing.T) {
	root := t.TempDir()
	original := filepath.Join(root, "original")
	require.NoError(t, os.WriteFile(original, []byte("example\n"), 0600))
	if err := os.Symlink(original, filepath.Join(root, "linked")); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	base, err := os.OpenRoot(root)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, base.Close()) })
	_, err = readIndexedTranscript(t.Context(), base, "linked", "")
	require.ErrorContains(t, err, "symbolic links")
}
