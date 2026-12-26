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
	require.NoError(t, os.Mkdir(filepath.Dir(original), 0o700))
	payload := []byte(`{"type":"user","sessionId":"` + id + `","uuid":"32243aae-de75-404d-8cd7-181939a2c2e7","parentUuid":null,"message":{"role":"user","content":"original"}}` + "\n")
	hash := fmt.Sprintf("%x", sha256.Sum256(payload))
	require.NoError(t, os.WriteFile(original, payload, 0o600))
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
	peer := cfg
	peer.LocalMachineName = "other"
	peer.SourceMachines = map[parser.AgentType]map[string]string{parser.AgentClaude: {root: "other"}}
	_, _, err = LocalTranscript(t.Context(), peer, &remote, hash)
	require.Error(t, err)
	peer.SourceMachines[parser.AgentClaude] = map[string]string{filepath.Dir(original): "other"}
	_, _, err = LocalTranscript(t.Context(), peer, &s, hash)
	require.ErrorContains(t, err, "another machine")
	outside := s
	outside.FilePath = new(filepath.Join(t.TempDir(), id+".jsonl"))
	_, _, err = LocalTranscript(t.Context(), cfg, &outside, hash)
	require.ErrorContains(t, err, "outside")
	mixed := append([]byte(nil), payload...)
	mixed = append(mixed, []byte(`{"type":"assistant","sessionId":"another","message":{"content":"other"}}`+"\n")...)
	require.ErrorContains(t, checkClaudePublication(t.Context(), mixed, id), "one session ID")
	reply := func(uuid string) string {
		return `{"type":"assistant","sessionId":"` + id + `","uuid":"` + uuid + `","parentUuid":"32243aae-de75-404d-8cd7-181939a2c2e7","message":{"role":"assistant","content":"another conversation"}}` + "\n"
	}
	branch := []byte(string(payload) + reply("42243aae-de75-404d-8cd7-181939a2c2e7") + reply("52243aae-de75-404d-8cd7-181939a2c2e7"))
	require.ErrorContains(t, checkClaudePublication(t.Context(), branch, id), "message chain")
	require.NoError(t, os.Mkdir(filepath.Join(root, "project", id), 0o700))
	_, _, err = LocalTranscript(t.Context(), cfg, &s, hash)
	require.ErrorContains(t, err, "companion")
}

func TestLocalTranscriptRejectsLinks(t *testing.T) {
	root := t.TempDir()
	original := filepath.Join(root, "original")
	require.NoError(t, os.WriteFile(original, []byte("example\n"), 0o600))
	if err := os.Symlink(original, filepath.Join(root, "linked")); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	base, err := os.OpenRoot(root)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, base.Close()) })
	_, err = readIndexedTranscript(t.Context(), base, "linked", "")
	require.ErrorContains(t, err, "symbolic links")
}

func TestLocalTranscriptCodex(t *testing.T) {
	const id = "12243aae-de75-404d-8cd7-181939a2c2e7"
	const key = "2026/04/21/rollout-2026-04-21T10-55-45-" + id + ".jsonl"
	root := t.TempDir()
	cfg := config.Config{AgentDirs: map[parser.AgentType][]string{parser.AgentCodex: {root}}}
	original := filepath.Join(root, filepath.FromSlash(key))
	require.NoError(t, os.MkdirAll(filepath.Dir(original), 0o700))
	s := db.Session{ID: "codex:" + id, Agent: "codex", Machine: "local", FilePath: &original}
	for _, tc := range []struct {
		name, extra string
		ok          bool
	}{
		{"standalone", `,"source":"cli"`, true},
		{"subagent", `,"source":{"subagent":{"thread_spawn":{}}}`, false},
		{"fork", `,"forked_from_id":"another"`, false},
		{"parent", `,"parent_thread_id":"parent"`, false},
		{"wrong thread", `,"session_id":"different"`, false},
		{"pages", `,"history_mode":"paginated"`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := []byte(`{"type":"session_meta","payload":{"id":"` + id + `"` + tc.extra + `}}` + "\n" + `{"type":"response_item","payload":{"type":"message","role":"user"}}` + "\n")
			require.NoError(t, os.WriteFile(original, payload, 0o600))
			name, data, err := LocalTranscript(t.Context(), cfg, &s, fmt.Sprintf("%x", sha256.Sum256(payload)))
			if !tc.ok {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, key, name)
			assert.Equal(t, payload, data)
			require.Error(t, checkCodexPublication(t.Context(), key, append(payload, payload...)))
			require.NoError(t, os.WriteFile(original+".zst", nil, 0o600))
			_, _, err = LocalTranscript(t.Context(), cfg, &s, fmt.Sprintf("%x", sha256.Sum256(payload)))
			require.ErrorContains(t, err, "duplicate compressed")
			require.NoError(t, os.Remove(original+".zst"))
		})
	}
}
