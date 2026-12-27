package s3reader

import (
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
func CheckIsolation(cfg config.Config, dir string) error {
	if !filepath.IsAbs(dir) {
		return errors.New("S3 reader directory must be absolute")
	}
	target, err := pathutil.ResolveAbsolute(dir)
	if err != nil {
		return err
	}
	for agent, roots := range cfg.AgentDirs {
		for _, root := range roots {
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

// ValidateRoots checks the paths used by the running reader. Provider reloads may change discovery roots while the daemon is following
// a bucket. Keep both decrypted working directories outside those roots.
func ValidateRoots(cfg config.Config) error {
	if len(cfg.S3Readers) == 0 {
		return nil
	}
	for _, name := range []string{"s3-reader-scratch", "s3-materialized"} {
		if err := CheckIsolation(cfg, filepath.Join(cfg.DataDir, name)); err != nil {
			return err
		}
	}
	return nil
}

// ReloadProviders retains subscriptions and their data directory for the
// lifetime of the scheduler. Subscription changes need a daemon restart.
func ReloadProviders(current, next config.Config) (config.Config, error) {
	next.S3Readers = current.S3Readers
	if len(current.S3Readers) != 0 {
		next.DataDir = current.DataDir
	}
	return next, ValidateRoots(next)
}
