package rawderive

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawsync"
)

func TestCaptureMembersRejectsSharedStores(t *testing.T) {
	t.Parallel()
	// Goose still stores messages after their session header disappears.
	// Normal discovery sees only the surviving session.
	file := filepath.Join(t.TempDir(), parser.GooseDBName)
	database, err := sql.Open("sqlite3", file)
	require.NoError(t, err)
	_, err = database.ExecContext(t.Context(), `
CREATE TABLE sessions(id TEXT PRIMARY KEY, working_dir TEXT, created_at TEXT, updated_at TEXT);
CREATE TABLE messages(id INTEGER PRIMARY KEY, message_id TEXT, session_id TEXT, role TEXT,
    content_json TEXT, created_timestamp INTEGER, timestamp TEXT, tokens INTEGER, metadata_json TEXT);
INSERT INTO sessions VALUES('visible','/allowed','2026-01-01 00:00:00','2026-01-01 00:00:01');
INSERT INTO messages(id, session_id, role, content_json, created_timestamp) VALUES
    (1,'visible','user','[{"type":"text","text":"allowed"}]',1700000000),
    (2,'excluded','user','[{"type":"text","text":"private"}]',1700000001);`)
	require.NoError(t, database.Close())
	require.NoError(t, err)
	goose, err := os.ReadFile(file)
	require.NoError(t, err)

	for _, tc := range []struct {
		agent        parser.AgentType
		source, path string
		body         []byte
	}{
		{parser.AgentGoose, parser.GooseDBName, parser.GooseDBName, goose},
		{parser.AgentHermes, "/fixture/hermes/state.db", "state.db", hermesCronStateDBBytes(t)},
	} {
		t.Run(string(tc.agent), func(t *testing.T) {
			t.Parallel()
			dispatch, manifest, tree := capturePolicyFixture(t, tc.agent, tc.source, tc.path, tc.body)
			parsed, err := dispatch.Parse(t.Context(), manifest, tree)
			require.NoError(t, err)
			require.True(t, parsed.Outcome.ResultSetComplete)
			require.Len(t, parsed.Outcome.Results, 1)
			if tc.agent == parser.AgentGoose {
				require.Equal(t, "goose:visible", parsed.Outcome.Results[0].Result.Session.ID)
			}
			members, err := dispatch.CaptureMembers(t.Context(), manifest, tree)
			require.Error(t, err)
			require.Empty(t, members)
		})
	}
}

func TestCaptureMembersAllowsPiTranscript(t *testing.T) {
	t.Parallel()
	body := []byte(`{"type":"session","id":"visible","cwd":"/allowed"}
{"type":"message","id":"u1","message":{"role":"user","content":"allowed"}}
`)
	dispatch, manifest, tree := capturePolicyFixture(t, parser.AgentPi, "/captures/project/visible.jsonl", "project/visible.jsonl", body)
	members, err := dispatch.CaptureMembers(t.Context(), manifest, tree)
	require.NoError(t, err)
	require.Len(t, members, 1)
	require.Equal(t, "pi:visible", members[0].ID)
}

func capturePolicyFixture(t *testing.T, agent parser.AgentType, source, path string, body []byte) (*ProviderParser, rawsync.CanonicalManifest, *Materialization) {
	t.Helper()
	manifest, objects := hostedCaseManifest(t, agent, source, map[string]string{path: string(body)})
	tree, err := (Materializer{Store: &materializerStore{objects: objects}, BaseDir: t.TempDir(), MaxTotalBytes: 1 << 20}).Materialize(t.Context(), manifest)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, tree.Cleanup()) })
	dispatch, err := NewProviderParser(parser.ProviderFactories(), "device")
	require.NoError(t, err)
	return dispatch, manifest, tree
}
