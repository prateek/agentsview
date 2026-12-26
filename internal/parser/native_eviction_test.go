package parser

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestInspectNativeTranscript(t *testing.T) {
	t.Parallel()
	const id = "11111111-1111-4111-8111-111111111111"
	const other = "22222222-2222-4222-8222-222222222222"
	const root = "33333333-3333-4333-8333-333333333333"
	const chat = id + ".jsonl"
	const rollout = "rollout-2026-01-01T00-00-00-" + id + ".jsonl"
	const user = `{"type":"user","sessionId":"` + id + `","uuid":"` + root + `","parentUuid":null,"message":{"role":"user","content":"hello"}}`
	const reply = `{"type":"assistant","sessionId":"` + id + `","uuid":"` + other + `","parentUuid":"` + root + `","message":{"role":"assistant","content":"answer"}}`
	const meta = `{"type":"session_meta","payload":{"id":"` + id + `"`
	for _, tc := range []struct {
		name                  string
		agent                 AgentType
		path, line            string
		standalone, pinsOther bool
	}{
		{"Claude", AgentClaude, chat, user + "\n" + reply, true, false},
		{"arbitrary JSON", AgentClaude, chat, `{}`, false, false},
		{"wrong filename", AgentClaude, "notes.jsonl", user, false, false},
		{"mismatched session", AgentClaude, chat, strings.Replace(user, id, other, 1), false, true},
		{"missing message identity", AgentClaude, chat, strings.Replace(user, root, "", 1), false, false},
		{"branch", AgentClaude, chat, user + "\n" + reply + "\n" + strings.Replace(reply, other, id, 1), false, false},
		{"missing ancestor", AgentClaude, chat, `{"type":"derived-from","v":1,"sessions":[{"via":"fork","id":"` + other + `"}]}` + "\n" + user, false, true},
		{"marked fork", AgentClaude, chat, `{"type":"system","forkedFrom":{"sessionId":"` + other + `"}}` + "\n" + user, false, true},
		{"background", AgentClaude, chat, strings.Replace(user, "{", `{"sessionKind":"bg",`, 1), false, false},
		{"sidechain", AgentClaude, chat, strings.Replace(user, "{", `{"isSidechain":true,`, 1), false, false},
		{"malformed", AgentClaude, chat, user + "\n{", false, false},
		{"Codex", AgentCodex, rollout, meta + `}}`, true, false},
		{"Codex matching session", AgentCodex, rollout, meta + `,"session_id":"` + id + `"}}`, true, false},
		{"Codex wrong session", AgentCodex, rollout, meta + `,"session_id":"` + other + `"}}`, false, true},
		{"Codex unknown", AgentCodex, rollout, `{}`, false, false},
		{"Codex mismatched id", AgentCodex, rollout, strings.Replace(meta, id, other, 1) + `}}`, false, true},
		{"Codex copied metadata", AgentCodex, rollout, meta + `}}` + "\n" + strings.Replace(meta, id, other, 1) + `}}`, false, true},
		{"Codex subagent", AgentCodex, rollout, meta + `,"source":{"subagent":{"thread_spawn":{"parent_thread_id":"` + other + `"}}}}}`, false, true},
		{"Codex child only", AgentCodex, rollout, meta + `,"thread_source":"subagent"}}`, false, false},
		{"Codex fork", AgentCodex, rollout, meta + `,"forked_from_id":"` + other + `"}}`, false, true},
		{"Codex paginated", AgentCodex, rollout, meta + `,"history_mode":"paginated"}}`, false, false},
		{"Codex page with base", AgentCodex, rollout, meta + `,"history_base":{"thread_id":"` + other + `"}}}`, false, true},
		{"Codex page filename", AgentCodex, strings.Replace(rollout, id, id+"_"+other, 1), meta + `}}`, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			info, err := InspectNativeTranscript(t.Context(), tc.agent, tc.path, strings.NewReader(tc.line+"\n"))
			require.NoError(t, err)
			require.Equal(t, tc.standalone, info.Standalone)
			require.Equal(t, tc.pinsOther, info.RelatedIDs[other])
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
			_, err := InspectNativeEviction(t.Context(), agent, path)
			require.Error(t, err)
			_, err = InspectNativeEviction(ctx, agent, path)
			require.ErrorIs(t, err, context.Canceled)
		}
	}
	// The best-effort parser continues to ignore unavailable lineage.
	_, found := CodexReplayParentID(dir)
	require.False(t, found)
}

func TestInspectNativeTranscriptRejectsAmbiguousLineage(t *testing.T) {
	t.Parallel()
	const id = "11111111-1111-4111-8111-111111111111"
	const parent = "22222222-2222-4222-8222-222222222222"
	const line = `{"type":"session_meta","payload":{"id":"` + id + `","originator":"cli","originator":"cli","parent_thread_id":"` + parent + `"}}`
	_, err := InspectNativeTranscript(t.Context(), AgentCodex, "rollout-2026-01-02T03-04-05-"+id+".jsonl", strings.NewReader(line+"\n"))
	require.ErrorContains(t, err, "ambiguous")
}
