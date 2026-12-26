package nativeevict

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDatedRollout(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	const file = "rollout-2026-01-02T03-04-05-11111111-1111-4111-8111-111111111111.jsonl"
	require.True(t, datedRollout(root, filepath.Join(root, "2026/01/02", file)))
	for _, dir := range []string{"", "2026/99/99", "2026/01/03", "2026/1/2", "../2026/01/02", "nested/2026/01/02"} {
		require.False(t, datedRollout(root, filepath.Join(root, dir, file)))
	}
}
