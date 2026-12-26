package raws3

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/rawsync"
	"go.kenn.io/kit/objectstore/s3"
)

func TestRejectUnsafeEndpoint(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		endpoint string
		loopback bool
		reason   string
	}{
		{"http://127.0.0.1:9000", false, "requires HTTPS"},
		{"http://storage.invalid", true, "requires HTTPS"},
		{"https://user@storage.invalid", false, "bare endpoint"},
		{"https://storage.invalid/extra", false, "bare endpoint"},
		{"https://storage.invalid?key=test", false, "bare endpoint"},
	} {
		t.Run(tc.endpoint, func(t *testing.T) {
			t.Parallel()
			_, err := Open(t.Context(), s3.Config{Endpoint: tc.endpoint, Bucket: "synthetic", AllowInsecureTransport: tc.loopback})
			require.ErrorContains(t, err, tc.reason)
		})
	}
}

func TestCommitSizeMatchesMaterializationLimit(t *testing.T) {
	t.Parallel()
	entries := []rawsync.Entry{{Length: MaxObjectBytes - 1}, {Length: 1}}
	require.NoError(t, CheckSourceSize(entries))
	entries[1].Length++
	require.ErrorIs(t, CheckSourceSize(entries), rawsync.ErrInvalid)
}

func TestCommitSlotsSeparateSources(t *testing.T) {
	t.Parallel()
	m := rawsync.Manifest{Provider: "claude", ConfiguredRootID: "test", SourceKey: "sample"}
	key := slot(m, 9)
	require.Less(t, key, slot(m, 10))
	m.SourceKey = "another"
	require.NotEqual(t, key, slot(m, 9))
	m.SourceKey = "sample"
	m.Provider = "codex"
	require.NotEqual(t, key, slot(m, 9))
	m.Provider = "claude"
	m.ConfiguredRootID = "different"
	require.NotEqual(t, key, slot(m, 9))
}
