package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawselection"
	"go.kenn.io/agentsview/internal/rawtest"
	"golang.org/x/sys/unix"
)

func TestRawS3APFS(t *testing.T) {
	base, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	claude := filepath.Join(base, "claude")
	rollouts := filepath.Join(base, "codex", "sessions")
	rawtest.Claude(t, claude)
	rawtest.CodexTools(t, rollouts)
	index := filepath.Join(filepath.Dir(rollouts), "session_index.jsonl")
	require.NoError(t, os.WriteFile(index, []byte("{}\n"), 0o600))
	var selected []rawselection.BackfillProvider
	for typ, root := range map[parser.AgentType]string{parser.AgentClaude: claude, parser.AgentCodex: rollouts} {
		provider, ok := parser.NewProvider(typ, parser.ProviderConfig{Roots: []string{root}})
		require.True(t, ok)
		selected = append(selected, rawselection.BackfillProvider{Provider: provider, ConfigEntries: []string{root}, ConfiguredRoots: []string{root}})
	}
	_, err = validateAPFSSnapshot(t.Context(), selected)
	require.ErrorIs(t, err, errAPFSSnapshot, "the writable fixture must fail the real kernel check")

	const snapshot = unix.MNT_RDONLY | unix.MNT_SNAPSHOT
	run := func(flags uint32, fsType, otherMount string) (string, error) {
		return checkAPFSInputs(t.Context(), selected, func(path string, st *unix.Statfs_t) error {
			copy(st.Fstypename[:], fsType)
			st.Flags = flags
			if path == otherMount {
				st.Fsid.Val[0]++
			}
			return nil
		})
	}
	id, err := run(snapshot, "apfs", "")
	require.NoError(t, err)
	require.NotEmpty(t, id)
	for _, tc := range []struct {
		name               string
		flags              uint32
		fsType, otherMount string
	}{
		{"writable", unix.MNT_SNAPSHOT, "apfs", ""},
		{"ordinary read-only mount", unix.MNT_RDONLY, "apfs", ""},
		{"other filesystem", snapshot, "hfs", ""},
		{"second volume", snapshot, "apfs", rollouts},
		{"companion on other volume", snapshot, "apfs", index},
		{"nested mount", snapshot, "apfs", filepath.Join(claude, "project")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := run(tc.flags, tc.fsType, tc.otherMount)
			assert.ErrorIs(t, err, errAPFSSnapshot)
		})
	}
	original := filepath.Join(filepath.Dir(index), "original.jsonl")
	require.NoError(t, os.Rename(index, original))
	require.NoError(t, os.Symlink(original, index))
	_, err = run(snapshot, "apfs", "")
	require.ErrorIs(t, err, errAPFSSnapshot, "a companion symlink on the same mount must fail before normalization")
	require.NoError(t, os.Remove(index))
	require.NoError(t, os.Rename(original, index))

	require.NoError(t, os.Symlink(index, filepath.Join(claude, "alias")))
	_, err = run(snapshot, "apfs", "")
	require.ErrorIs(t, err, errAPFSSnapshot)
}
