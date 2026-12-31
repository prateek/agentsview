package nativeevict

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"go.kenn.io/agentsview/internal/ctxio"
	"golang.org/x/sys/unix"
)

// AT_NODELETEBUSY in Darwin's sys/fcntl.h. Older kernels may reject it.
const nativeNoDeleteBusy = 0x4000

var (
	errNativeUnsafe  = errors.New("native transcript must be a single user-owned regular file on local APFS")
	errNativeChanged = errors.New("native transcript changed or differs from recovery")
	errNativeBusy    = errors.New("native transcript is busy or busy-file protection is unavailable")
)

type nativeEntry struct {
	dir  int
	name string
}

func openNativeEntry(ctx context.Context, path string) (nativeEntry, error) {
	if err := ctx.Err(); err != nil {
		return nativeEntry{}, err
	}
	if !filepath.IsAbs(path) || path != filepath.Clean(path) || path == "/" {
		return nativeEntry{}, errNativeUnsafe
	}
	dir, err := unix.Open(filepath.Dir(path), unix.O_CLOEXEC|unix.O_DIRECTORY|unix.O_NOFOLLOW_ANY, 0)
	if err != nil {
		return nativeEntry{}, errNativeUnsafe
	}
	var fs unix.Statfs_t
	if unix.Fstatfs(dir, &fs) != nil || unix.ByteSliceToString(fs.Fstypename[:]) != "apfs" ||
		fs.Flags&(unix.MNT_LOCAL|unix.MNT_RDONLY|unix.MNT_SNAPSHOT) != unix.MNT_LOCAL {
		unix.Close(dir)
		return nativeEntry{}, errNativeUnsafe
	}
	return nativeEntry{dir, filepath.Base(path)}, nil
}

func nativeOldEnough(st *unix.Stat_t, before time.Time) bool {
	cutoff := before.UnixNano()
	return st.Mtim.Nano() < cutoff && st.Ctim.Nano() < cutoff && st.Btim.Nano() < cutoff
}

// A rolled-back rename updates ctime. Skip the download and preserve the
// attempt budget until the file passes the same age test as the open inode.
func nativeCandidateReady(path string, size int64, before time.Time) bool {
	var st unix.Stat_t
	return unix.Lstat(path, &st) == nil && st.Mode&unix.S_IFMT == unix.S_IFREG &&
		st.Size == size && nativeOldEnough(&st, before)
}

func sameNative(a, b unix.Stat_t) bool {
	return a.Dev == b.Dev && a.Ino == b.Ino && a.Btim == b.Btim && a.Uid == b.Uid &&
		a.Mode == b.Mode && a.Size == b.Size && a.Mtim == b.Mtim
}

// Check descriptor and name on both sides of the read. Staging changes ctime,
// so compare ctime only within this read, and check age before the move.
func (e nativeEntry) verify(ctx context.Context, digest [32]byte) (unix.Stat_t, error) {
	var start, end unix.Stat_t
	if err := ctx.Err(); err != nil {
		return start, err
	}
	if unix.Fstatat(e.dir, e.name, &start, unix.AT_SYMLINK_NOFOLLOW) != nil ||
		start.Mode&unix.S_IFMT != unix.S_IFREG || start.Uid != uint32(os.Geteuid()) || start.Nlink != 1 {
		return start, errNativeUnsafe
	}
	fd, err := unix.Openat(e.dir, e.name, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return start, errNativeUnsafe
	}
	f := os.NewFile(uintptr(fd), e.name)
	defer f.Close()
	if unix.Fstat(fd, &end) != nil || !sameNative(start, end) || start.Ctim != end.Ctim {
		return start, errNativeChanged
	}
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(ctxio.Reader{Context: ctx, Reader: f}, start.Size+1))
	if err != nil || n != start.Size || [32]byte(h.Sum(nil)) != digest ||
		unix.Fstatat(e.dir, e.name, &end, unix.AT_SYMLINK_NOFOLLOW) != nil ||
		!sameNative(start, end) || start.Ctim != end.Ctim || end.Nlink != 1 {
		return start, errNativeChanged
	}
	return start, nil
}

// The caller holds the journal lock and reserves an exclusive private staging
// directory. A nil recheck means preview. Never unlink a provider pathname
// or replace a newly created file.
func detachNative(ctx context.Context, path, staged string, digest [32]byte, before time.Time, recheck removalCheck) (string, error) {
	src, err := openNativeEntry(ctx, path)
	if err != nil {
		return "deferred", err
	}
	defer unix.Close(src.dir)
	original, err := src.verify(ctx, digest)
	if err != nil {
		return "deferred", err
	}
	if !nativeOldEnough(&original, before) {
		return "deferred", errors.New("native transcript is too recent")
	}
	if recheck == nil {
		return "eligible", nil
	}
	dst, err := openNativeEntry(ctx, staged)
	if err != nil {
		return "deferred", err
	}
	defer unix.Close(dst.dir)
	if err := src.detach(ctx, dst, original, digest, recheck); err != nil {
		return "deferred", err
	}
	return "removed", nil
}

func (src nativeEntry) detach(ctx context.Context, dst nativeEntry, original unix.Stat_t, digest [32]byte, recheck removalCheck) error {
	var dir unix.Stat_t
	if unix.Fstat(dst.dir, &dir) != nil || dir.Dev != original.Dev || dir.Uid != uint32(os.Geteuid()) || dir.Mode&0o777 != 0o700 {
		return errNativeUnsafe
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if unix.RenameatxNp(src.dir, src.name, dst.dir, dst.name, unix.RENAME_EXCL) != nil {
		return errNativeChanged
	}
	if err := dst.discard(ctx, src.dir, original, digest, recheck); err != nil {
		// If a probe could not be removed, recovery needs the staged
		// original to prove the two links refer to the same file.
		if errors.Is(err, errNativeStaged) {
			return err
		}
		return errors.Join(err, src.restore(dst))
	}
	if unix.Fsync(dst.dir) != nil {
		return errNativeStaged
	}
	return nil
}

// Rollback is mandatory even after cancellation. Leave any new transcript in
// place and retain the staged original if its old name is already in use.
func (src nativeEntry) restore(dst nativeEntry) error {
	if unix.RenameatxNp(dst.dir, dst.name, src.dir, src.name, unix.RENAME_EXCL) != nil ||
		unix.Fsync(src.dir) != nil || unix.Fsync(dst.dir) != nil {
		return errNativeStaged
	}
	return nil
}

func (dst nativeEntry) discard(ctx context.Context, sourceDir int, original unix.Stat_t, digest [32]byte, recheck removalCheck) error {
	var staged unix.Stat_t
	if unix.Fsync(dst.dir) != nil || unix.Fsync(sourceDir) != nil ||
		unix.Fstatat(dst.dir, dst.name, &staged, unix.AT_SYMLINK_NOFOLLOW) != nil ||
		!sameNative(staged, original) || staged.Nlink != 1 {
		return errNativeChanged
	}
	if err := dst.checkIdle(ctx, original); err != nil {
		return err
	}
	// Any writer that closed before the busy check may have appended a turn.
	// Re-read the detached file after proving all previous handles are gone.
	now, err := dst.verify(ctx, digest)
	if err != nil || !sameNative(now, original) {
		return errNativeChanged
	}
	// The archive may have advanced while the transcript was being hashed.
	// Recheck the signed head, then confirm that the staged inode stayed put.
	if err := recheck(ctx); err != nil {
		return fmt.Errorf("%w: %w", errArchiveChanged, err)
	}
	var final unix.Stat_t
	if unix.Fstatat(dst.dir, dst.name, &final, unix.AT_SYMLINK_NOFOLLOW) != nil ||
		!sameNative(now, final) || now.Ctim != final.Ctim || final.Nlink != 1 {
		return errNativeChanged
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if unix.Unlinkat(dst.dir, dst.name, nativeNoDeleteBusy) != nil {
		return errNativeBusy
	}
	return nil
}

// Test busy-file enforcement on a redundant link to this very inode while we
// hold it open. Only a second successful probe after closing our descriptor
// allows removal. Provider processes cannot reopen it at its old name.
func (dst nativeEntry) checkIdle(ctx context.Context, original unix.Stat_t) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	fd, err := unix.Openat(dst.dir, dst.name, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return errNativeBusy
	}
	probe := dst.name + ".probe"
	if unix.Linkat(dst.dir, dst.name, dst.dir, probe, 0) != nil {
		unix.Close(fd)
		return errNativeBusy
	}
	held := unix.Unlinkat(dst.dir, probe, nativeNoDeleteBusy)
	unix.Close(fd)
	if held == nil {
		return errNativeBusy
	}
	if errors.Is(held, unix.EBUSY) && unix.Unlinkat(dst.dir, probe, nativeNoDeleteBusy) == nil {
		return nil
	}
	// Clean only the redundant probe inside the locked private staging
	// directory. The original remains at dst.name for exclusive rollback.
	var first, second unix.Stat_t
	if unix.Fstatat(dst.dir, dst.name, &first, unix.AT_SYMLINK_NOFOLLOW) != nil ||
		unix.Fstatat(dst.dir, probe, &second, unix.AT_SYMLINK_NOFOLLOW) != nil ||
		first.Dev != original.Dev || first.Ino != original.Ino || first.Nlink != 2 ||
		second.Dev != first.Dev || second.Ino != first.Ino || second.Nlink != 2 ||
		unix.Unlinkat(dst.dir, probe, 0) != nil {
		return errors.Join(errNativeBusy, errNativeStaged)
	}
	return errNativeBusy
}

func redundantNativeProbe(staged string) bool {
	var st unix.Stat_t
	return unix.Lstat(staged, &st) == nil && st.Uid == uint32(os.Geteuid()) && st.Nlink == 2
}

// atime changes on reads and cannot distinguish a content change. APFS
// supplies the inode birth time and a nanosecond status-change timestamp.
type lineageStamp [2]struct {
	dev                     int32
	ino                     uint64
	size                    int64
	birth, change, modified unix.Timespec
}

func stampLineage(ctx context.Context, path string, sibling bool) (lineageStamp, bool) {
	var stamp lineageStamp
	entry, err := openNativeEntry(ctx, path)
	if err != nil {
		return stamp, false
	}
	defer unix.Close(entry.dir)
	for i := range stamp {
		name := entry.name
		if i == 1 {
			if !sibling {
				break
			}
			name += ".zst"
		}
		var stat unix.Stat_t
		err := unix.Fstatat(entry.dir, name, &stat, unix.AT_SYMLINK_NOFOLLOW)
		if i == 1 && errors.Is(err, unix.ENOENT) {
			break
		}
		if err != nil || stat.Mode&unix.S_IFMT != unix.S_IFREG || stat.Nlink != 1 || stat.Ino == 0 {
			return stamp, false
		}
		s := &stamp[i]
		s.dev, s.ino, s.size = stat.Dev, stat.Ino, stat.Size
		s.birth, s.change, s.modified = stat.Btim, stat.Ctim, stat.Mtim
	}
	return stamp, true
}
