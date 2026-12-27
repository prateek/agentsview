// Package selectiontest constructs raw selection fixtures for command and provider tests.
package selectiontest

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/parsertest/hermesfixture"
)

func HermesConfig(t *testing.T, roots ...string) config.Config {
	t.Helper()
	dataDir := t.TempDir()
	t.Setenv("AGENTSVIEW_DATA_DIR", dataDir)
	t.Setenv("HOME", t.TempDir())
	t.Setenv("HERMES_SESSIONS_DIR", "")
	quoted := make([]string, 0, len(roots))
	for _, root := range roots {
		quoted = append(quoted, strconv.Quote(root))
	}
	body := "hermes_sessions_dirs = [" + strings.Join(quoted, ", ") + "]\n"
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, "config.toml"), []byte(body), 0o600))
	cfg, err := config.LoadReadOnlyFor(config.ScopeLocal)
	require.NoError(t, err)
	return cfg
}

func WriteHermesProfileState(t *testing.T, profile, sessionID string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(profile, 0o700))
	state := hermesfixture.OpenState(t, profile)
	_, err := state.ExecContext(t.Context(), `INSERT INTO sessions (id, source, started_at) VALUES (?, 'cli', 1778767200)`, sessionID)
	require.NoError(t, err)
	require.NoError(t, state.Close())
}
