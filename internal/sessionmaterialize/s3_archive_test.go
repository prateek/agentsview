package sessionmaterialize

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawderive"
	"go.kenn.io/agentsview/internal/rawsync"
	"go.kenn.io/agentsview/internal/s3reader"
)

type revisionObjects map[string][]byte

func (objects revisionObjects) CopyObject(ctx context.Context, _ string, ref rawsync.ObjectRef, dst io.Writer) (rawsync.ObjectInfo, error) {
	if err := ctx.Err(); err != nil {
		return rawsync.ObjectInfo{}, err
	}
	body, ok := objects[ref.SHA256]
	if !ok {
		return rawsync.ObjectInfo{}, rawsync.ErrNotFound
	}
	_, err := dst.Write(body)
	return rawsync.ObjectInfo{Ref: ref}, err
}

func revisionFixture(t *testing.T, agent parser.AgentType, key, id string, inputs map[string][]byte) (*db.Session, rawsync.CanonicalManifest, *rawderive.Materialization) {
	t.Helper()
	m := rawsync.Manifest{
		SchemaVersion: rawsync.ManifestSchemaVersion, Kind: rawsync.ManifestSnapshot,
		Provider: agent, ConfiguredRootID: "root", SourceKey: key, CaptureID: "fixture",
		CapturedAt: time.Unix(1000, 0),
	}
	store := revisionObjects{}
	for name, body := range inputs {
		ref := rawsync.ObjectRef{SHA256: fmt.Sprintf("%x", sha256.Sum256(body)), Length: int64(len(body))}
		store[ref.SHA256] = body
		m.Entries = append(m.Entries, rawsync.Entry{Path: name, Type: "file", Length: ref.Length, Objects: []rawsync.ObjectRef{ref}})
	}
	identity, err := rawsync.NewAuthIdentity("archive", "machine")
	require.NoError(t, err)
	rev, err := rawsync.ValidateAndCanonicalize(identity, m, rawsync.DefaultManifestLimits())
	require.NoError(t, err)
	tree, err := (rawderive.Materializer{Store: store, BaseDir: t.TempDir(), MaxTotalBytes: maxSourceBytes}).Materialize(t.Context(), rev)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, tree.Cleanup()) })
	uri := "s3-archive://laptop/" + strings.Repeat("a", 64) + "/" + rev.ManifestID
	return &db.Session{ID: "laptop~" + id, Machine: "laptop", Agent: string(agent), FilePath: &uri}, rev, tree
}

func TestS3RevisionClaudeIsolated(t *testing.T) {
	t.Parallel()
	const id = "019eb791-cf7d-75c1-8439-9ed74c122e02"
	const primary = "project/" + id + ".jsonl"
	data := []byte(`{"type":"user","sessionId":"` + id + `","message":{"content":"synthetic"}}` + "\n" +
		`{"type":"worktree-state","sessionId":"` + id + `","worktreeSession":{"worktreePath":"/previous"}}` + "\n")
	session, rev, tree := revisionFixture(t, parser.AgentClaude, "/source/"+primary, id, map[string][]byte{
		primary: data, "project/" + id + "/tool-results/tool.txt": []byte("fixture result"),
	})
	cfg := config.Config{DataDir: t.TempDir()}
	cwd := t.TempDir()
	result, err := installS3Revision(t.Context(), cfg, session, cwd, rev, tree)
	require.NoError(t, err)
	assert.Equal(t, *session.FilePath, result.Source)
	assert.Equal(t, "installed", result.Status)
	assert.Contains(t, result.Command, "CLAUDE_CONFIG_DIR")
	assert.Contains(t, result.Command, rev.ManifestID)
	assert.Contains(t, result.Command, "claude --resume")
	require.Len(t, result.Paths, 2)
	assert.Contains(t, result.Paths[0], filepath.Join("s3-materialized", "laptop", rev.ManifestID, "projects"))
	expected := append([]byte(nil), data...)
	expected = append(expected, `{"type":"worktree-state","worktreeSession":null,"sessionId":"`+id+`"}`+"\n"...)
	assertInstalledBytes(t, result.Paths, [][]byte{[]byte("fixture result"), expected})
	again, err := installS3Revision(t.Context(), cfg, session, cwd, rev, tree)
	require.NoError(t, err)
	assert.Equal(t, "unchanged", again.Status)

	// A local continuation is user data. A second installation never replaces it.
	require.NoError(t, os.WriteFile(result.Paths[1], []byte("continued"), 0o600))
	_, err = installS3Revision(t.Context(), cfg, session, cwd, rev, tree)
	require.ErrorIs(t, err, errDestinationDiffers)
	assertInstalledBytes(t, result.Paths, [][]byte{[]byte("fixture result"), []byte("continued")})
}

func TestS3RevisionCodexPinnedPage(t *testing.T) {
	t.Parallel()
	const thread = "11111111-1111-4111-8111-111111111111"
	const first = "sessions/rollout-2026-01-01T01-00-00-" + thread + ".jsonl"
	const child = thread + "_22222222-2222-4222-8222-222222222222"
	const next = "sessions/rollout-2026-01-02T01-00-00-" + child + ".jsonl"
	old := codexPageBytes(thread, "", 0)
	page := codexPageBytes(thread, thread, len(old))
	cfg := config.Config{DataDir: t.TempDir()}
	cwd := t.TempDir()
	for _, tc := range []struct {
		key   string
		files map[string][]byte
		want  [][]byte
	}{
		{thread, map[string][]byte{first: old, next: page}, [][]byte{old}},
		{child, map[string][]byte{first: old, next: page}, [][]byte{old, page}},
		{child, map[string][]byte{next: page}, nil},
	} {
		id := "codex:" + tc.key
		session, rev, tree := revisionFixture(t, parser.AgentCodex, id, id, tc.files)
		result, err := installS3Revision(t.Context(), cfg, session, cwd, rev, tree)
		if tc.want == nil {
			require.ErrorContains(t, err, "missing Codex ancestor")
			assert.NoDirExists(t, filepath.Join(cfg.DataDir, "s3-materialized", "laptop", rev.ManifestID))
			continue
		}
		require.NoError(t, err)
		assert.Equal(t, *session.FilePath, result.Source)
		assert.Contains(t, result.Command, "CODEX_HOME")
		assert.Contains(t, result.Command, rev.ManifestID)
		assert.Contains(t, result.Command, "codex resume")
		assertInstalledBytes(t, result.Paths, tc.want)
		retry, err := installS3Revision(t.Context(), cfg, session, cwd, rev, tree)
		require.NoError(t, err)
		assert.Equal(t, "unchanged", retry.Status)
		for _, name := range result.Paths {
			assert.Contains(t, name, filepath.Join("s3-materialized", "laptop", rev.ManifestID, "sessions"))
		}
	}
}

func TestS3RevisionCodexRejectsLocalContinuation(t *testing.T) {
	t.Parallel()
	const thread = "11111111-1111-4111-8111-111111111111"
	const first = "sessions/rollout-2026-01-01T01-00-00-" + thread + ".jsonl"
	const next = "rollout-2026-01-02T01-00-00-" + thread + "_22222222-2222-4222-8222-222222222222.jsonl"
	old := codexPageBytes(thread, "", 0)
	page := codexPageBytes(thread, thread, len(old))
	for _, subdir := range []string{"sessions", "archived_sessions"} {
		t.Run(subdir, func(t *testing.T) {
			t.Parallel()
			cfg := config.Config{DataDir: t.TempDir()}
			cwd := t.TempDir()
			session, rev, tree := revisionFixture(t, parser.AgentCodex, "codex:"+thread, "codex:"+thread, map[string][]byte{first: old})
			result, err := installS3Revision(t.Context(), cfg, session, cwd, rev, tree)
			require.NoError(t, err)
			require.Len(t, result.Paths, 1)
			// A revert creates another page without changing the original rollout.
			dir := filepath.Join(cfg.DataDir, "s3-materialized", session.Machine, rev.ManifestID, subdir, "2026", "01", "02")
			require.NoError(t, os.MkdirAll(dir, 0o700))
			child := filepath.Join(dir, next)
			require.NoError(t, os.WriteFile(child, page, 0o600))
			retry, err := installS3Revision(t.Context(), cfg, session, cwd, rev, tree)
			require.ErrorIs(t, err, errDestinationDiffers)
			assert.Empty(t, retry.Command)
			assertInstalledBytes(t, []string{result.Paths[0], child}, [][]byte{old, page})
		})
	}
}

func TestS3RevisionIsolation(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	dir := filepath.Join(root, "private", "receiver")
	for _, overlap := range []string{root, dir, filepath.Join(dir, "projects"), filepath.Join(root, "PRIVATE")} {
		cfg := config.Config{AgentDirs: map[parser.AgentType][]string{parser.AgentClaude: {overlap}}}
		require.ErrorContains(t, s3reader.CheckIsolation(t.Context(), cfg, dir), "overlaps")
	}
	cfg := config.Config{AgentDirs: map[parser.AgentType][]string{parser.AgentCodex: {filepath.Join(root, "private2"), "s3://bucket/laptop/raw/codex"}}}
	require.NoError(t, s3reader.CheckIsolation(t.Context(), cfg, dir))
	link := filepath.Join(root, "alias")
	if err := os.Symlink(dir, link); err != nil {
		t.Skipf("symlinks unavailable: %s", err)
	}
	cfg.AgentDirs[parser.AgentClaude] = []string{filepath.Join(link, "projects")}
	require.ErrorContains(t, s3reader.CheckIsolation(t.Context(), cfg, dir), "overlaps")
	require.ErrorContains(t, checkArchiveDir(t.Context(), filepath.Join(link, "projects")), "linked directory")
}

func TestS3RevisionRequiresOwnership(t *testing.T) {
	t.Parallel()
	source := "s3-archive://laptop/invalid"
	session := &db.Session{ID: "laptop~11111111-1111-4111-8111-111111111111", Agent: "claude", FilePath: &source}
	_, err := MaterializeWithDB(t.Context(), config.Config{}, nil, session, t.TempDir())
	require.ErrorContains(t, err, "S3 archive materialization requires")
}
