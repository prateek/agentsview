package nativeevict

import (
	"encoding/json/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNativeJournal(t *testing.T) {
	t.Parallel()
	for _, step := range []string{"intent", "moved", "probe", "replaced", "removed", "unknown probe"} {
		t.Run(step, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			dir, err := filepath.EvalSymlinks(t.TempDir())
			require.NoError(t, err)
			file := filepath.Join(dir, "session.jsonl")
			intent := nativeIntent{ID: strings.Repeat("b", 64), Path: file}
			journal := Journal(filepath.Join(dir, "staging"))
			require.NoError(t, journal.Prepare(ctx, false))
			buf, err := json.Marshal(intent)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(journal.path("intent.json"), buf, 0o600))
			require.NoError(t, os.WriteFile(file, []byte("original"), 0o600))
			staged := journal.path("original")
			if step != "intent" {
				require.NoError(t, os.Rename(file, staged))
			}
			switch step {
			case "probe":
				require.NoError(t, os.Link(staged, staged+".probe"))
			case "removed":
				require.NoError(t, os.Remove(staged))
			case "replaced":
				require.NoError(t, os.WriteFile(file, []byte("new"), 0o600))
			case "unknown probe":
				require.NoError(t, os.WriteFile(staged+".probe", []byte("new"), 0o600))
			}
			require.ErrorIs(t, journal.Prepare(ctx, false), errNativePending)
			if step == "replaced" || step == "unknown probe" {
				require.Error(t, journal.Prepare(ctx, true))
				data, err := os.ReadFile(staged)
				require.NoError(t, err)
				require.Equal(t, "original", string(data))
				other := file
				if step == "unknown probe" {
					other = staged + ".probe"
				}
				data, err = os.ReadFile(other)
				require.NoError(t, err)
				require.Equal(t, "new", string(data))
				return
			}
			require.NoError(t, journal.Prepare(ctx, true))
			require.NoError(t, journal.Prepare(ctx, true))
			require.NoFileExists(t, journal.path("intent.json"))
			require.NoFileExists(t, staged)
			require.NoFileExists(t, staged+".probe")
			if step == "removed" {
				require.NoFileExists(t, file)
				return
			}
			data, err := os.ReadFile(file)
			require.NoError(t, err)
			require.Equal(t, "original", string(data))
		})
	}
}
