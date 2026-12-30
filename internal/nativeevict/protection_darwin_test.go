package nativeevict

import (
	"crypto/ed25519"
	"encoding/json/v2"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/s3protect"
)

func TestRemovalTrustAnchorCannotChangeDuringApply(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ctx := t.Context()
	pub, _, err := ed25519.GenerateKey(nil)
	require.NoError(t, err)
	p := Protection{PublicKeyPath: filepath.Join(dir, "policy.json")}
	write := func(minimum int64) {
		t.Helper()
		data, err := json.Marshal(s3protect.Policy{PublicKey: pub, MinimumRemaining: minimum})
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(p.PublicKeyPath, data, 0o600))
	}
	write(0)
	_, err = p.loadPolicy(ctx)
	require.Error(t, err)
	write(3600)
	_, err = p.loadPolicy(ctx)
	require.NoError(t, err)
	write(1)
	_, err = p.loadPolicy(ctx)
	require.ErrorContains(t, err, "changed")
	write(3600)
	require.NoError(t, os.Chmod(p.PublicKeyPath, 0o666))
	_, err = p.loadPolicy(ctx)
	require.Error(t, err)
	link := filepath.Join(dir, "link")
	require.NoError(t, os.Chmod(p.PublicKeyPath, 0o600))
	require.NoError(t, os.Symlink(p.PublicKeyPath, link))
	_, err = s3protect.ReadReceipt(ctx, link)
	require.Error(t, err)
	require.NoError(t, os.WriteFile(p.PublicKeyPath, make([]byte, 4097), 0o600))
	_, err = s3protect.ReadReceipt(ctx, p.PublicKeyPath)
	require.Error(t, err)
}
