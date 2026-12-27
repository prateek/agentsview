package s3reader

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawcapture"
	"go.kenn.io/agentsview/internal/rawcheckpoint"
	"go.kenn.io/agentsview/internal/rawderive"
	"go.kenn.io/agentsview/internal/rawsync"
	"go.kenn.io/agentsview/internal/rawtest"
	"go.kenn.io/agentsview/internal/testjsonl"
)

type capturedObjects struct{ store *rawcheckpoint.Store }

func (s capturedObjects) CopyObject(
	ctx context.Context, _ string, ref rawsync.ObjectRef, dst io.Writer,
) (rawsync.ObjectInfo, error) {
	if err := ctx.Err(); err != nil {
		return rawsync.ObjectInfo{}, err
	}
	content, err := os.ReadFile(s.store.ObjectPath(ref))
	if err != nil {
		return rawsync.ObjectInfo{}, err
	}
	_, err = dst.Write(content)
	return rawsync.ObjectInfo{Ref: ref}, err
}

// Use the actual capture plan and remove the sender before parsing to catch
// accidental lookups outside the verified materialization.
func captureInput(
	t *testing.T, agent parser.AgentType, root, nativeID string,
) (rawsync.CanonicalManifest, capturedObjects) {
	t.Helper()
	ctx := t.Context()
	provider, ok := parser.NewProvider(agent, parser.ProviderConfig{Roots: []string{root}})
	require.True(t, ok)
	source, found, err := provider.FindSource(ctx, parser.FindSourceRequest{RawSessionID: nativeID})
	require.NoError(t, err)
	require.True(t, found)
	store, err := rawcheckpoint.Open(ctx, filepath.Join(t.TempDir(), "checkpoint.db"))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, store.Close()) })
	id, err := rawsync.NewAuthIdentity("tenant", "device")
	require.NoError(t, err)
	require.NoError(t, store.SetDevice(ctx, id.DeviceID))
	_, err = rawcapture.New(store).Capture(ctx, provider, source)
	require.NoError(t, err)
	raw, found, err := store.FinalizeNextManifest(ctx, id.DeviceID)
	require.NoError(t, err)
	require.True(t, found)
	manifest, err := rawsync.ValidateAndCanonicalize(id, raw, rawsync.DefaultManifestLimits())
	require.NoError(t, err)
	require.NoError(t, os.RemoveAll(root))
	return manifest, capturedObjects{store}
}

func capturedSource(
	t *testing.T, agent parser.AgentType, root, nativeID string,
) (rawsync.CanonicalManifest, *rawderive.Materialization) {
	t.Helper()
	manifest, objects := captureInput(t, agent, root, nativeID)
	tree, err := (rawderive.Materializer{
		Store: objects, BaseDir: t.TempDir(), MaxTotalBytes: 1 << 20,
	}).Materialize(t.Context(), manifest)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, tree.Cleanup()) })
	return manifest, tree
}

func TestPrepareWritesClaude(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	rawtest.Claude(t, root)
	m, mat := capturedSource(t, parser.AgentClaude, root, rawtest.ClaudeID)
	path := "s3-archive://laptop/source/" + m.ManifestID
	writes, err := prepareWrites(t.Context(), config.Config{}, "laptop", path, m, mat)
	require.NoError(t, err)
	require.Len(t, writes, 1)
	w := writes[0]
	assert.Equal(t, "laptop~"+rawtest.ClaudeID, w.Session.ID)
	assert.Equal(t, "laptop", w.Session.Machine)
	require.NotNil(t, w.Session.FilePath)
	assert.Equal(t, path, *w.Session.FilePath)
	assert.Equal(t, db.CurrentDataVersion(), w.DataVersion)
	assert.True(t, w.ReplaceMessages)
	assert.True(t, w.ReplaceSessionTotal)
	assert.False(t, w.RejectMessageCountDecrease)
	assert.Equal(t, 1, w.Signals.SecretLeakCount)
	assert.Len(t, w.Findings, 1)
	require.Len(t, w.Messages, 3)
	require.Len(t, w.Messages[1].ToolCalls, 1)
	call := w.Messages[1].ToolCalls[0]
	assert.Equal(t, w.Session.ID, call.SessionID)
	assert.Equal(t, "Error: synthetic build failure\n", call.ResultContent)
	assert.Equal(t, 7, w.Messages[1].OutputTokens)
	assert.Equal(t, 116, w.Messages[1].ContextTokens)

	blocked := config.Config{ResultContentBlockedCategories: []string{"bash"}}
	writes, err = prepareWrites(t.Context(), blocked, "laptop", path, m, mat)
	require.NoError(t, err)
	require.Len(t, writes, 1)
	require.Len(t, writes[0].Messages[1].ToolCalls, 1)
	assert.Empty(t, writes[0].Messages[1].ToolCalls[0].ResultContent)

	usage := config.Config{ArchiveContent: config.ArchiveContentUsage}
	writes, err = prepareWrites(t.Context(), usage, "laptop", path, m, mat)
	require.NoError(t, err)
	require.Len(t, writes, 1)
	assert.Empty(t, writes[0].Findings)
	assert.Empty(t, writes[0].Messages[0].Content)
	assert.Equal(t, 7, writes[0].Messages[1].OutputTokens)
}

func TestPrepareWritesCodex(t *testing.T) {
	t.Parallel()
	root := filepath.Join(t.TempDir(), "sessions")
	rawtest.CodexTools(t, root)
	m, mat := capturedSource(t, parser.AgentCodex, root, rawtest.CodexToolsID)
	writes, err := prepareWrites(t.Context(), config.Config{}, "laptop", "s3-archive://laptop/source/"+m.ManifestID, m, mat)
	require.NoError(t, err)
	require.Len(t, writes, 1)
	w := writes[0]
	assert.Equal(t, "laptop~codex:"+rawtest.CodexToolsID, w.Session.ID)
	assert.Equal(t, 9, w.Session.TotalOutputTokens)
	var calls []db.ToolCall
	for _, msg := range w.Messages {
		assert.Equal(t, w.Session.ID, msg.SessionID)
		calls = append(calls, msg.ToolCalls...)
	}
	require.Len(t, calls, 1)
	assert.Equal(t, w.Session.ID, calls[0].SessionID)
	require.Len(t, calls[0].ResultEvents, 1)
	assert.Equal(t, "bash: python3: command not found", calls[0].ResultEvents[0].Content)
}

func TestPrepareWritesCodexFork(t *testing.T) {
	t.Parallel()
	for name, includeParent := range map[string]bool{"resolved": true, "missing parent": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			root := filepath.Join(t.TempDir(), "sessions")
			rawtest.CodexFork(t, root)
			if includeParent {
				rawtest.CodexParent(t, root)
			}
			m, mat := capturedSource(t, parser.AgentCodex, root, rawtest.CodexChildID)
			writes, err := prepareWrites(t.Context(), config.Config{}, "laptop", "s3-archive://laptop/source/"+m.ManifestID, m, mat)
			if !includeParent {
				require.Error(t, err)
				assert.Empty(t, writes)
				return
			}
			require.NoError(t, err)
			require.Len(t, writes, 1)
			require.NotNil(t, writes[0].Session.ParentSessionID)
			assert.Equal(t, "laptop~codex:"+rawtest.CodexParentID, *writes[0].Session.ParentSessionID)
		})
	}
}

func TestPrepareWritesClaudeBranches(t *testing.T) {
	t.Parallel()
	receiver := filepath.Join(t.TempDir(), "reader-only")
	require.NoError(t, os.MkdirAll(filepath.Join(receiver, ".git"), 0o700))
	cwd := filepath.Join(receiver, "project")
	require.NoError(t, os.Mkdir(cwd, 0o700))
	const stamp = "2026-07-06T12:00:00Z"
	body := testjsonl.NewSessionBuilder().
		AddClaudeUserWithUUID(stamp, "Start", "u", "", cwd).
		AddClaudeAssistantWithUUID(stamp, "Branch", "a", "u")
	for _, branch := range []string{"left", "right"} {
		parent := "a"
		for i := range 4 {
			id := fmt.Sprintf("%s-%d", branch, i)
			body.AddClaudeUserWithUUID(stamp, "Prompt "+id, "u-"+id, parent, cwd).
				AddClaudeAssistantWithUUID(stamp, "Answer "+id, "a-"+id, "u-"+id)
			parent = "a-" + id
		}
	}
	root := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(root, "project"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(root, "project", "fork.jsonl"), []byte(body.String()), 0o600))
	m, mat := capturedSource(t, parser.AgentClaude, root, "fork")
	path := "s3-archive://laptop/source/" + m.ManifestID
	writes, err := prepareWrites(t.Context(), config.Config{}, "laptop", path, m, mat)
	require.NoError(t, err)
	require.Len(t, writes, 2)
	assert.NotEqual(t, writes[0].Session.ID, writes[1].Session.ID)
	for _, w := range writes {
		assert.Equal(t, "project", w.Session.Project)
		require.NotNil(t, w.Session.FilePath)
		assert.Equal(t, path, *w.Session.FilePath)
		assert.Contains(t, w.Session.ID, "laptop~fork")
	}
}

func TestPrepareWritesRejectsIncompleteCapture(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	path := rawtest.Claude(t, root)
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	require.NoError(t, err)
	_, err = file.WriteString(`{"type":"user","uuid":"cut-off"`)
	require.NoError(t, file.Close())
	require.NoError(t, err)
	m, mat := capturedSource(t, parser.AgentClaude, root, rawtest.ClaudeID)
	writes, err := prepareWrites(t.Context(), config.Config{}, "laptop", "s3-archive://laptop/source/"+m.ManifestID, m, mat)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), root)
	assert.NotContains(t, err.Error(), "cut-off")
	assert.Empty(t, writes)
}
