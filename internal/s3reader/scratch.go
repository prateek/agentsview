package s3reader

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"github.com/gofrs/flock"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/rawderive"
)

// withScratch serializes both indexing and resume across processes. The
// caller checks source isolation before the catalog walk. Keep the lock
// through the callback's deferred cleanup, so every tree present on the
// next entry is abandoned. Never unlink the lock while waiters may exist.
func withScratch(ctx context.Context, cfg config.Config, work func(string) error) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	base := scratchDir(cfg)
	if !filepath.IsAbs(base) {
		return errors.New("S3 reader scratch directory must be absolute")
	}
	if err := os.MkdirAll(cfg.DataDir, 0o700); err != nil {
		return err
	}
	path := base + ".lock"
	if info, err := os.Lstat(path); err == nil {
		if !info.Mode().IsRegular() {
			return errors.New("invalid S3 reader scratch lock")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	lock := flock.New(path)
	held, err := lock.TryLockContext(ctx, 100*time.Millisecond)
	if err != nil {
		return err
	}
	if !held {
		return errors.New("could not acquire S3 reader scratch lock")
	}
	defer func() { err = errors.Join(err, lock.Close()) }()
	opened, err := lock.Stat()
	if err != nil {
		return err
	}
	current, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !current.Mode().IsRegular() || !os.SameFile(opened, current) {
		return errors.New("S3 reader scratch lock changed")
	}
	if err := os.Mkdir(base, 0o700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	info, err := os.Lstat(base)
	if err != nil {
		return err
	}
	if !info.IsDir() || (runtime.GOOS != "windows" && info.Mode().Perm()&0o077 != 0) {
		return errors.New("S3 reader scratch must be a private directory")
	}
	if err := rawderive.CleanAbandonedMaterializations(base); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return work(base)
}
