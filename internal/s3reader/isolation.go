package s3reader

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"go.kenn.io/agentsview/internal/artifact"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/pathutil"
)

// CheckIsolation keeps plaintext scratch and installed homes out of local
// discovery. Resolve links even when the destination has not been created.
func CheckIsolation(ctx context.Context, cfg config.Config, dir string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !filepath.IsAbs(dir) {
		return errors.New("S3 reader directory must be absolute")
	}
	target, err := pathutil.ResolveAbsolute(dir)
	if err != nil {
		return err
	}
	for agent, roots := range cfg.AgentDirs {
		for _, root := range roots {
			if err := ctx.Err(); err != nil {
				return err
			}
			if root == "" || strings.HasPrefix(root, "s3://") {
				continue
			}
			local, err := pathutil.ResolveAbsolute(root)
			if err != nil {
				return fmt.Errorf("checking %s source root: %w", agent, err)
			}
			overlap, err := artifact.PathsOverlap(target, local)
			if err != nil {
				return fmt.Errorf("checking %s source isolation: %w", agent, err)
			}
			if overlap {
				return fmt.Errorf("S3 reader directory overlaps a configured %s source root", agent)
			}
		}
	}
	return nil
}

var managedDirs = [...]string{"s3-reader-scratch", "s3-materialized"}

// CheckCaptureRoots also applies without a subscription. A resumed process
// can inherit its managed Claude or Codex home and use another writer profile.
func CheckCaptureRoots(ctx context.Context, dataDir string, roots []string) error {
	for _, root := range roots {
		if err := ctx.Err(); err != nil {
			return err
		}
		local, err := pathutil.ResolveAbsolute(root)
		if err != nil {
			return errors.New("cannot verify raw source isolation")
		}
		if err := CheckCapturePath(local); err != nil {
			return err
		}
		if dataDir == "" {
			continue
		}
		for _, name := range managedDirs {
			target, err := pathutil.ResolveAbsolute(filepath.Join(dataDir, name))
			if err != nil {
				return errors.New("cannot verify managed S3 reader path")
			}
			overlap, err := artifact.PathsOverlap(target, local)
			if err != nil {
				return errors.New("cannot verify raw source isolation")
			}
			if overlap {
				return errManagedCapture
			}
		}
	}
	return nil
}

var errManagedCapture = errors.New("raw source overlaps managed S3 reader files. Select a separate local provider home")

// CheckCapturePath catches managed directories in either a resolved local
// root or a manifest entry nested under a broader root in another profile.
func CheckCapturePath(path string) error {
	for component := range strings.SplitSeq(filepath.ToSlash(path), "/") {
		for _, name := range managedDirs {
			if strings.EqualFold(component, name) {
				return errManagedCapture
			}
		}
	}
	return nil
}

// ValidateRoots also covers a fresh profile that inherits CLAUDE_CONFIG_DIR
// or CODEX_HOME from a session resumed under another profile.
func ValidateRoots(ctx context.Context, cfg config.Config) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for agent, roots := range cfg.AgentDirs {
		if cfg.AgentDisabled(agent) {
			continue
		}
		for _, root := range roots {
			if root == "" || strings.HasPrefix(strings.ToLower(root), "s3://") {
				continue
			}
			if err := CheckCaptureRoots(ctx, "", []string{root}); err != nil {
				return err
			}
		}
	}
	if len(cfg.S3Readers) == 0 {
		return nil
	}
	for _, name := range managedDirs {
		if err := CheckIsolation(ctx, cfg, filepath.Join(cfg.DataDir, name)); err != nil {
			return err
		}
	}
	return nil
}

// ReloadProviders retains subscriptions and their data directory for the
// lifetime of the scheduler. Subscription changes need a daemon restart.
func ReloadProviders(ctx context.Context, current, next config.Config) (config.Config, error) {
	next.S3Readers = current.S3Readers
	if len(current.S3Readers) != 0 {
		next.DataDir = current.DataDir
	}
	return next, ValidateRoots(ctx, next)
}
