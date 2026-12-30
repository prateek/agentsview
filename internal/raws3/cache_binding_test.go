//go:build darwin || linux

package raws3

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestCacheBindingCanonicalAndLegacy(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cache := newCacheFixture(t)
	cache.Destination = "https://Storage.example:443/bucket/mode"
	id, _, _ := cache.install(t, "one")
	cache.Destination = "https://storage.example/bucket/mode"
	_, err := cache.Populate(ctx, id)
	require.NoError(t, err)
	for _, tc := range []struct{ old, current string }{
		{"https://storage.example:443/bucket/mode", "https://storage.example/bucket/mode"},
		{"https://STORAGE.example:443/bucket/mode", "https://STORAGE.example:443/bucket/mode"},
	} {
		value := fmt.Sprintf("agentsview-raw-cache-1\n%x\n", sha256.Sum256([]byte(tc.old)))
		marker := filepath.Join(cache.Directory, cacheMarker)
		require.NoError(t, os.WriteFile(marker, []byte(value), 0o600))
		cache.Destination = tc.current
		_, err = cache.Evict(ctx, id, Retention{OlderThan: time.Hour})
		require.NoError(t, err)
		data, err := os.ReadFile(marker)
		require.NoError(t, err)
		require.Equal(t, value, string(data), "preview must not rewrite the marker")
		_, err = cache.Populate(ctx, id)
		require.NoError(t, err)
		cache.Destination = "https://storage.example/bucket/mode"
		_, err = cache.Populate(ctx, id)
		require.NoError(t, err)
	}
	for _, wrong := range []string{"https://storage.example:444/bucket/mode", "https://storage.example/bucket/other"} {
		cache.Destination = wrong
		_, err = cache.Populate(ctx, id)
		require.ErrorContains(t, err, "destination")
	}
}
