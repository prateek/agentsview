package main

import (
	"encoding/json/v2"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/service"
)

func TestLoadMaterializeSessionMissing(t *testing.T) {
	database, err := db.OpenIsolatedContext(t.Context(), filepath.Join(t.TempDir(), "sessions.db"))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, database.Close()) })

	session, err := loadMaterializeSession(t.Context(), database, "missing-id", "missing")
	assert.Nil(t, session)
	require.EqualError(t, err, "session not in local archive: missing")
}

func TestSessionMaterializeRejectsRemoteBackends(t *testing.T) {
	for _, flag := range []string{"--server=http://127.0.0.1:1", "--pg", "--server-token-file="} {
		t.Run(flag, func(t *testing.T) {
			newAgentDataDir(t)
			_, err := executeCommand(newRootCommand(), "session", "materialize", "fixture", "--cwd", t.TempDir(), flag)
			require.ErrorContains(t, err, "requires the local archive")
		})
	}
}

func TestSessionMaterializeUsageOnly(t *testing.T) {
	newAgentDataDir(t)
	t.Setenv("AGENTSVIEW_ARCHIVE_CONTENT", "usage")
	_, err := executeCommand(newRootCommand(), "session", "materialize", "fixture", "--cwd", t.TempDir())
	require.ErrorContains(t, err, "archive_content=usage")
}

func TestSessionMaterializeExpectedManifestSyntax(t *testing.T) {
	dataDir, cwd := newAgentDataDir(t), t.TempDir()
	full := strings.Repeat("a", 64)
	for _, value := range []string{"", full[:63], full + "a", strings.ToUpper(full), full[:63] + "z", full + " "} {
		_, err := executeCommand(newRootCommand(), "session", "materialize", "fixture", "--cwd", cwd, "--expected-manifest="+value)
		require.ErrorContains(t, err, "--expected-manifest requires 64 lowercase hexadecimal characters", "value %q", value)
	}
	assertNoLocalSessionsDB(t, dataDir)
}

func TestSessionMaterializeExpectedManifest(t *testing.T) {
	dataDir, cwd := newAgentDataDir(t), t.TempDir()
	database, err := db.OpenIsolatedContext(t.Context(), sessionsDBPath(dataDir))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, database.Close()) })
	const id = "laptop~11111111-1111-4111-8111-111111111111"
	source, displayed, current := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	session := db.Session{
		ID: id, Agent: "claude", Machine: "laptop", Project: "fixture", MessageCount: 2, UserMessageCount: 2,
		FilePath: new(db.S3SessionPath("laptop", source, displayed)),
	}
	require.NoError(t, database.UpsertSession(t.Context(), session))
	registerSQLiteDaemonRuntime(t, dataDir)
	seedSearchMessage(t, dataDir, id, "needle")
	output, err := executeCommand(newRootCommand(), "session", "search", "needle", "--json")
	require.NoError(t, err)
	page := decodeCLIJSON[service.ContentSearchResult](t, output)
	require.Len(t, page.Matches, 1)
	hit := page.Matches[0]
	require.Equal(t, id, hit.SessionID)
	require.Equal(t, displayed, hit.S3ManifestID)

	session.FilePath = new(db.S3SessionPath("laptop", source, current))
	require.NoError(t, database.UpsertSession(t.Context(), session))
	for _, tc := range []struct{ expected, want string }{
		{hit.S3ManifestID, "indexed S3 revision changed"},
		{source, "indexed S3 revision changed"},
		// An exact match still needs the configured reader. A missing reader
		// must never fall back to another source with the same native ID.
		{current, "S3 archive reader is no longer configured"},
	} {
		out, err := executeCommand(newRootCommand(), "session", "materialize", id, "--cwd", cwd, "--expected-manifest", tc.expected)
		require.ErrorContains(t, err, tc.want)
		assert.NotContains(t, out, "claude --resume")
	}
	assert.NoDirExists(t, filepath.Join(dataDir, "s3-materialized"))
}

func TestCodexMaterializeCommand(t *testing.T) {
	dataDir := newAgentDataDir(t)
	root, home, cwd := t.TempDir(), t.TempDir(), filepath.Join(t.TempDir(), "checkout space")
	require.NoError(t, os.Mkdir(cwd, 0o700))
	t.Setenv("CODEX_HOME", home)
	t.Setenv("CODEX_SESSIONS_DIR", "")
	const machine = "0123456789abcdef0123456789abcdef"
	const id = "11111111-1111-4111-8111-111111111111"
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, "telemetry-install-id"), []byte(machine), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, "config.toml"), []byte(fmt.Sprintf("[agents.codex]\ndirs = [%q]\n", root)), 0o600))
	name := filepath.Join(root, "2026", "01", "01", "rollout-2026-01-01T01-00-00-"+id+".jsonl")
	require.NoError(t, os.MkdirAll(filepath.Dir(name), 0o700))
	require.NoError(t, os.WriteFile(name, []byte(fmt.Sprintf(`{"type":"session_meta","payload":{"id":%q}}`+"\n", id)), 0o600))
	database, err := db.OpenIsolatedContext(t.Context(), filepath.Join(dataDir, "sessions.db"))
	require.NoError(t, err)
	require.NoError(t, database.UpsertSession(t.Context(), db.Session{ID: "codex:" + id, Agent: "codex", Machine: machine, Project: "fixture", FilePath: &name}))
	require.NoError(t, database.Close())
	_, err = executeCommand(newRootCommand(), "session", "materialize", "codex:"+id, "--cwd", cwd, "--expected-manifest", strings.Repeat("a", 64))
	require.ErrorContains(t, err, "--expected-manifest requires a versioned S3 session")
	assert.NoDirExists(t, filepath.Join(home, "sessions"))
	output, err := executeCommand(newRootCommand(), "session", "materialize", "codex:"+id, "--cwd", cwd, "--json")
	require.NoError(t, err, output)
	var result struct {
		Command string   `json:"command"`
		Paths   []string `json:"paths"`
		Status  string   `json:"status"`
	}
	require.NoError(t, json.Unmarshal([]byte(output), &result))
	assert.Equal(t, "installed", result.Status)
	require.Len(t, result.Paths, 1)
	assert.Equal(t, filepath.Base(name), filepath.Base(result.Paths[0]))
	assert.Contains(t, result.Command, "codex resume ")
	assert.Contains(t, result.Command, id)
	assert.Contains(t, result.Command, " -C ")
	assert.Contains(t, result.Command, cwd)
	human, err := executeCommand(newRootCommand(), "session", "materialize", "codex:"+id, "--cwd", cwd)
	require.NoError(t, err, human)
	assert.Contains(t, human, result.Command)
	require.NoError(t, os.Remove(name))
	output, err = executeCommand(newRootCommand(), "session", "materialize", "codex:"+id, "--cwd", cwd)
	require.Error(t, err)
	assert.NotContains(t, output, "codex resume")
}
