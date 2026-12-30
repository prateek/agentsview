package testutil

import (
	"errors"
	"os"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

// RequireSymlinkOrSkip creates a symlink from link to target, skipping the test
// when the platform or filesystem does not support symlinks. The target must
// exist first: os.Symlink on Windows types the link (file vs directory) by
// statting the target at creation time, and a link created before its
// directory target exists becomes a file symlink whose directory reads later
// fail with access denied.
func RequireSymlinkOrSkip(t *testing.T, target, link string) {
	t.Helper()
	_, statErr := os.Stat(target)
	require.NoError(t, statErr,
		"symlink target must exist before creating the link")
	err := os.Symlink(target, link)
	if err == nil {
		return
	}
	if errors.Is(err, syscall.EPERM) ||
		errors.Is(err, syscall.EACCES) ||
		errors.Is(err, os.ErrPermission) ||
		errors.Is(err, syscall.ENOSYS) ||
		errors.Is(err, syscall.ENOTSUP) {
		t.Skip("symlinks not supported:", err)
	}
	require.NoError(t, err, "symlink")
}
