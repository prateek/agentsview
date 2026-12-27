package raws3

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"

	"go.kenn.io/agentsview/internal/rawsync"
	"go.kenn.io/kit/atomicfile"
)

type cacheIdentity struct {
	Device  uint64 `json:"device"`
	Inode   uint64 `json:"inode"`
	Changed int64  `json:"changed_ns"`
}

type copyInventory struct {
	files map[string]cacheIdentity
	dirs  []string
	bytes int64
}

// Every inventory, including a partly retired copy, is verified against
// the same catalog entries. No local receipt can add a path or vouch for bytes.
type cacheLayout struct {
	files map[string]rawsync.Entry
	dirs  map[string]bool
}

func layoutFor(m rawsync.Manifest) cacheLayout {
	layout := cacheLayout{files: make(map[string]rawsync.Entry, len(m.Entries)), dirs: map[string]bool{".": true}}
	for _, entry := range m.Entries {
		name := path.Join(string(m.Provider), m.ConfiguredRootID, entry.Path)
		layout.files[name] = entry
		for dir := path.Dir(name); !layout.dirs[dir]; dir = path.Dir(dir) {
			layout.dirs[dir] = true
		}
	}
	return layout
}

func (i copyInventory) matches(receipt cacheReceipt, partial bool) bool {
	if !partial && len(i.files) != len(receipt.Files) {
		return false
	}
	for name, identity := range i.files {
		if orig, ok := receipt.Files[name]; !ok || orig != identity {
			return false
		}
	}
	return true
}

func (l cacheLayout) inspect(ctx context.Context, path string, seal bool) (copyInventory, error) {
	var inv copyInventory
	root, err := openCopyRoot(ctx, path)
	if err != nil {
		return inv, err
	}
	defer root.Close()
	inv.files = make(map[string]cacheIdentity)
	err = fs.WalkDir(root.FS(), ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.IsDir() && l.dirs[name] {
			inv.dirs = append(inv.dirs, name)
			return nil
		}
		expected, ok := l.files[name]
		if !ok || !entry.Type().IsRegular() || expected.Length > MaxObjectBytes-inv.bytes {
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
		info, err := f.Stat()
		if err != nil || info.Size() != expected.Length {
			return errors.New("cache file size differs from manifest")
		}
		if err := verifyEntryChunks(ctx, f, expected); err != nil {
			return err
		}
		after, err := cacheFileID(f)
		if err != nil || before != after {
			return errors.New("cache file changed during verification")
		}
		inv.bytes += expected.Length
		inv.files[name] = after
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
