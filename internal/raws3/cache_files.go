package raws3

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"

	"go.kenn.io/agentsview/internal/ctxio"
	"go.kenn.io/kit/atomicfile"
)

type cacheIdentity struct {
	Device  uint64 `json:"device"`
	Inode   uint64 `json:"inode"`
	Changed int64  `json:"changed_ns"`
}

type copyInventory struct {
	files   map[string]cacheIdentity
	digests map[string][sha256.Size]byte
	dirs    []string
	bytes   int64
}

func (i copyInventory) matches(proof copyInventory, receipt cacheReceipt, partial bool) bool {
	if !partial && (len(i.files) != len(proof.files) || !slices.Equal(i.dirs, proof.dirs)) {
		return false
	}
	// During recovery, only a subset can be left. Never treat an unexpected
	// path, replacement inode or edited companion as cleanup residue.
	for _, name := range i.dirs {
		if _, ok := slices.BinarySearch(proof.dirs, name); !ok {
			return false
		}
	}
	for name, identity := range i.files {
		orig, ok := receipt.Files[name]
		digest, found := proof.digests[name]
		if !ok || !found || orig != identity || digest != i.digests[name] {
			return false
		}
	}
	return true
}

func inspectCopy(ctx context.Context, path string, seal bool) (copyInventory, error) {
	var inv copyInventory
	root, err := openCopyRoot(ctx, path)
	if err != nil {
		return inv, err
	}
	defer root.Close()
	inv.files = make(map[string]cacheIdentity)
	inv.digests = make(map[string][sha256.Size]byte)
	err = fs.WalkDir(root.FS(), ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.IsDir() {
			inv.dirs = append(inv.dirs, name)
			return nil
		}
		if !entry.Type().IsRegular() {
			return errors.New("unsupported cache member")
		}
		f, err := root.Open(name)
		if err != nil {
			return err
		}
		defer f.Close()
		if seal {
			// No writable handle survives publication. An external chmod or
			// reintroduction changes the identity recorded in the receipt.
			if err := f.Chmod(0o400); err != nil {
				return err
			}
			if err := f.Sync(); err != nil {
				return err
			}
		}
		before, err := cacheFileID(f)
		if err != nil {
			return err
		}
		hash := sha256.New()
		n, err := io.Copy(hash, io.LimitReader(ctxio.Reader{Context: ctx, Reader: f}, MaxObjectBytes-inv.bytes+1))
		if err != nil {
			return err
		}
		after, err := cacheFileID(f)
		if err != nil || before != after || n > MaxObjectBytes-inv.bytes {
			return errors.New("cache file changed or exceeds size limit")
		}
		inv.bytes += n
		inv.files[name] = after
		inv.digests[name] = [sha256.Size]byte(hash.Sum(nil))
		return nil
	})
	slices.Sort(inv.dirs)
	return inv, err
}

// Remove only the names just checked. An unexpected child blocks rmdir. On
// interruption the receipt and retiring tree remain for fresh verification.
func (i copyInventory) remove(ctx context.Context, stage string) error {
	root, err := openCopyRoot(ctx, stage)
	if err != nil {
		return err
	}
	defer root.Close()
	for name, want := range i.files {
		if err := ctx.Err(); err != nil {
			return err
		}
		f, err := root.Open(name)
		if err != nil {
			return err
		}
		actual, err := cacheFileID(f)
		closeErr := f.Close()
		if err != nil || closeErr != nil || actual != want {
			return errors.New("cache file changed during removal")
		}
		if err := root.Remove(name); err != nil {
			return err
		}
	}
	for _, name := range slices.Backward(i.dirs) {
		if name != "." {
			if err := root.Remove(name); err != nil {
				return err
			}
		}
	}
	if err := os.Remove(stage); err != nil {
		return err
	}
	return atomicfile.SyncDir(filepath.Dir(stage))
}

func openCopyRoot(ctx context.Context, path string) (*os.Root, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	info, err := os.Lstat(path)
	if err != nil || !info.IsDir() {
		return nil, errors.New("expected cache directory")
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, err
	}
	opened, err := root.Stat(".")
	if err != nil || !os.SameFile(info, opened) {
		root.Close()
		return nil, errors.New("cache tree changed")
	}
	return root, nil
}
