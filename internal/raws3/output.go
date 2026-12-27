package raws3

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/gofrs/flock"
	"go.kenn.io/agentsview/internal/rawderive"
	"go.kenn.io/kit/atomicfile"
	"go.kenn.io/kit/safefileio"
)

// Keys and restores publish by a single exclusive rename. A killed process
// can leave private data behind. Retrying the same destination reclaims
// only its marked staging directory, never a glob in the user's directory.
func publishDirectory(ctx context.Context, dest string, build func(string) error) (resultErr error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	for len(dest) > 0 && os.IsPathSeparator(dest[len(dest)-1]) {
		dest = dest[:len(dest)-1]
	}
	if dest == "" {
		return errors.New("S3 output needs a new directory")
	}
	dir := outputScratch(dest)
	if err := prepareOutput(ctx, dir); err != nil {
		return err
	}
	lock, err := lockOutput(ctx, dir)
	if err != nil {
		return err
	}
	tree := filepath.Join(dir, "tree")
	cleanup := func(ctx context.Context) error {
		if err := checkOutputLock(ctx, lock); err != nil {
			return err
		}
		return errors.Join(rawderive.CleanAbandonedMaterializations(dir), os.RemoveAll(tree))
	}
	defer func() {
		// Cancellation must not leave decrypted output or key material.
		if err := cleanup(context.WithoutCancel(ctx)); err != nil {
			resultErr = errors.Join(resultErr, err, lock.Close())
			return
		}
		// Retire the marker while still locked. Windows requires closing the
		// lock handle before removing the remaining empty directory.
		resultErr = errors.Join(resultErr,
			os.Remove(filepath.Join(dir, ".owner")), lock.Close(),
			os.Remove(lock.Path()), os.Remove(dir))
	}()
	if err := cleanup(ctx); err != nil {
		return err
	}
	if err := os.Mkdir(tree, 0o700); err != nil {
		return err
	}
	if err := build(tree); err != nil {
		return err
	}
	if err := checkOutputLock(ctx, lock); err != nil {
		return err
	}
	if err := atomicfile.RenameNoReplace(tree, dest); err != nil {
		return err
	}
	return atomicfile.SyncDir(filepath.Dir(dest))
}

func checkOutputLock(ctx context.Context, lock *flock.Flock) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	opened, err := lock.Stat()
	if err != nil {
		return err
	}
	current, err := os.Lstat(lock.Path())
	if err != nil || !os.SameFile(current, opened) {
		return errors.New("S3 output lock changed")
	}
	return safefileio.ValidatePrivateDir(filepath.Dir(lock.Path()))
}

func lockOutput(ctx context.Context, dir string) (*flock.Flock, error) {
	lockPath := filepath.Join(dir, ".active")
	fi, err := os.Lstat(lockPath)
	if err != nil || !fi.Mode().IsRegular() {
		return nil, errors.New("invalid S3 output lock")
	}
	lock := flock.New(lockPath, flock.SetFlag(os.O_RDWR))
	held, err := lock.TryLock()
	if err != nil {
		return nil, err
	}
	if !held {
		return nil, errors.New("another S3 operation is staging this destination")
	}
	want := filepath.Base(dir)
	data, err := readCacheFile(ctx, filepath.Join(dir, ".owner"), int64(len(want)))
	if err != nil || string(data) != want {
		return nil, errors.Join(errors.New("unexpected S3 staging directory"), err, lock.Close())
	}
	return lock, nil
}

func outputScratch(dest string) string {
	key := sha256.Sum256([]byte(filepath.Base(dest)))
	return filepath.Join(filepath.Dir(dest), fmt.Sprintf(".agentsview-s3-%x", key[:16]))
}

// Initialize ownership and the lock before exposing the directory to other
// processes. A crash before the rename leaves no keys or transcript content.
func prepareOutput(ctx context.Context, dir string) (resultErr error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, err := os.Lstat(dir); !errors.Is(err, os.ErrNotExist) {
		return safefileio.ValidatePrivateDir(dir)
	}
	tmp, err := os.MkdirTemp(filepath.Dir(dir), ".agentsview-init-")
	if err != nil {
		return err
	}
	defer func() {
		if resultErr != nil {
			resultErr = errors.Join(resultErr, os.RemoveAll(tmp))
		}
	}()
	if err := safefileio.EnsurePrivateDirShallow(tmp); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(tmp, ".active"), nil, 0o600); err != nil {
		return err
	}
	if err := atomicfile.WriteNew(filepath.Join(tmp, ".owner"), []byte(filepath.Base(dir)), atomicfile.WithPrivate()); err != nil {
		return err
	}
	return atomicfile.RenameNoReplace(tmp, dir)
}
