//go:build darwin || linux

package raws3

import (
	"context"
	"errors"
	"os"
	"path"
	"slices"

	"golang.org/x/sys/unix"
)

func removeCacheDirs(ctx context.Context, root *os.Root, dirs []string) error {
	// A file or symlink may have replaced a directory since inspection.
	for _, name := range slices.Backward(dirs) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if name == "." {
			continue
		}
		parent, err := root.OpenFile(path.Dir(name), unix.O_DIRECTORY, 0)
		if err != nil {
			return err
		}
		err = unix.Unlinkat(int(parent.Fd()), path.Base(name), unix.AT_REMOVEDIR)
		if err := errors.Join(err, parent.Close()); err != nil {
			return err
		}
	}
	return unix.Rmdir(root.Name())
}

func lockCache(dir *os.File) error {
	if err := unix.Flock(int(dir.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return errors.New("cache is busy or directory locking is unavailable")
	}
	return nil
}

func cacheFileID(f *os.File) (cacheIdentity, error) {
	var stat unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &stat); err != nil {
		return cacheIdentity{}, err
	}
	if stat.Mode&unix.S_IFMT != unix.S_IFREG || stat.Mode&0o7777 != 0o400 || stat.Nlink != 1 {
		return cacheIdentity{}, errors.New("expected a private read-only regular file")
	}
	device := uint64(stat.Dev) //nolint:unconvert,nolintlint // Dev is int32 on Darwin and uint64 on Linux.
	return cacheIdentity{Device: device, Inode: stat.Ino, Changed: stat.Ctim.Nano()}, nil
}
