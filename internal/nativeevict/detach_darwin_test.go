package nativeevict

import (
	"context"
	"crypto/sha256"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func approveRemoval(ctx context.Context) error { return ctx.Err() }

func nativeDetachFixture(t *testing.T) (string, string, [32]byte) {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	var fs unix.Statfs_t
	require.NoError(t, unix.Statfs(root, &fs))
	if unix.ByteSliceToString(fs.Fstypename[:]) != "apfs" || fs.Flags&unix.MNT_LOCAL == 0 {
		t.Skip("native eviction requires local APFS")
	}
	path := filepath.Join(root, "session.jsonl")
	data := []byte("first")
	require.NoError(t, os.WriteFile(path, data, 0o600))
	stage := filepath.Join(root, "stage")
	require.NoError(t, os.Mkdir(stage, 0o700))
	return path, filepath.Join(stage, "saved"), sha256.Sum256(data)
}

func TestDetachNative(t *testing.T) {
	t.Parallel()
	path, staged, digest := nativeDetachFixture(t)
	before := time.Now().Add(time.Hour)
	action, err := detachNative(t.Context(), path, staged, digest, before, nil)
	require.NoError(t, err)
	require.Equal(t, "eligible", action)
	require.FileExists(t, path)
	require.NoFileExists(t, staged)
	action, err = detachNative(t.Context(), path, staged, digest, before, approveRemoval)
	require.NoError(t, err)
	require.Equal(t, "removed", action)
	require.NoFileExists(t, path)
	require.NoFileExists(t, staged)
	require.NoFileExists(t, staged+".probe")
}

func TestDetachNativeBusy(t *testing.T) {
	t.Parallel()
	path, staged, digest := nativeDetachFixture(t)
	writer, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close() })
	action, err := detachNative(t.Context(), path, staged, digest, time.Now().Add(time.Hour), approveRemoval)
	require.ErrorIs(t, err, errNativeBusy)
	require.Equal(t, "deferred", action)
	_, err = writer.WriteString(" and last")
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "first and last", string(data))
	require.NoFileExists(t, staged)
	require.NoFileExists(t, staged+".probe")
}

func TestDetachNativeGuards(t *testing.T) {
	t.Parallel()
	for _, test := range []string{"stale receipt", "recent restore", "linked", "symlink", "occupied staging", "untrusted staging", "occupied probe"} {
		t.Run(test, func(t *testing.T) {
			t.Parallel()
			path, staged, digest := nativeDetachFixture(t)
			before := time.Now().Add(time.Hour)
			alias := path + ".alias"
			switch test {
			case "stale receipt":
				digest[0] ^= 1
			case "recent restore":
				before = time.Now().Add(-time.Hour)
				old := before.Add(-time.Hour)
				require.NoError(t, os.Chtimes(path, old, old))
			case "linked":
				require.NoError(t, os.Link(path, alias))
			case "symlink":
				require.NoError(t, os.Symlink(path, alias))
				path = alias
			case "occupied staging":
				require.NoError(t, os.WriteFile(staged, []byte("other"), 0o600))
			case "occupied probe":
				require.NoError(t, os.WriteFile(staged+".probe", []byte("other"), 0o600))
			case "untrusted staging":
				require.NoError(t, os.Chmod(filepath.Dir(staged), 0o755))
			}
			action, err := detachNative(t.Context(), path, staged, digest, before, approveRemoval)
			require.Error(t, err)
			require.Equal(t, "deferred", action)
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, "first", string(data))
		})
	}
}

func TestDetachNativeChangedAfterVerification(t *testing.T) {
	t.Parallel()
	for _, test := range []string{"replacement with identical bytes", "closed writer restoring mtime"} {
		t.Run(test, func(t *testing.T) {
			t.Parallel()
			path, staged, digest := nativeDetachFixture(t)
			src, err := openNativeEntry(t.Context(), path)
			require.NoError(t, err)
			t.Cleanup(func() { _ = unix.Close(src.dir) })
			dst, err := openNativeEntry(t.Context(), staged)
			require.NoError(t, err)
			t.Cleanup(func() { _ = unix.Close(dst.dir) })
			original, err := src.verify(t.Context(), digest)
			require.NoError(t, err)
			want := "other"
			if test == "replacement with identical bytes" {
				require.NoError(t, os.Rename(path, path+".old"))
				want = "first"
			}
			require.NoError(t, os.WriteFile(path, []byte(want), 0o600))
			old := time.Unix(0, original.Mtim.Nano())
			require.NoError(t, os.Chtimes(path, old, old))
			require.ErrorIs(t, src.detach(t.Context(), dst, original, digest, approveRemoval), errNativeChanged)
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, want, string(data))
			require.NoFileExists(t, staged)
		})
	}
}

func TestDetachNativePreservesRecreatedSource(t *testing.T) {
	t.Parallel()
	path, staged, _ := nativeDetachFixture(t)
	src, err := openNativeEntry(t.Context(), path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = unix.Close(src.dir) })
	dst, err := openNativeEntry(t.Context(), staged)
	require.NoError(t, err)
	t.Cleanup(func() { _ = unix.Close(dst.dir) })
	require.NoError(t, os.Rename(path, staged))
	require.NoError(t, os.WriteFile(path, []byte("replacement"), 0o600))
	require.ErrorIs(t, src.restore(dst), errNativeStaged)
	for name, want := range map[string]string{path: "replacement", staged: "first"} {
		data, err := os.ReadFile(name)
		require.NoError(t, err)
		require.Equal(t, want, string(data))
	}
}

func TestNativeProofRecheckPreservesConcurrentEdits(t *testing.T) {
	t.Parallel()
	path, staged, digest := nativeDetachFixture(t)
	before := time.Now().Add(time.Hour)
	recheck := func(context.Context) error {
		// Restore the previous size and mtime after editing the detached file.
		// The final check must still catch the changed ctime.
		info, err := os.Stat(staged)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(staged, []byte("other"), 0o600))
		return os.Chtimes(staged, info.ModTime(), info.ModTime())
	}
	action, err := detachNative(t.Context(), path, staged, digest, before, recheck)
	require.ErrorIs(t, err, errNativeChanged)
	require.Equal(t, "deferred", action)
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "other", string(data))
	require.NoFileExists(t, staged)
}
