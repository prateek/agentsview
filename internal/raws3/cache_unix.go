//go:build darwin || linux

package raws3

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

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
