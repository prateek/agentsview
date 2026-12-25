package raws3

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"

	"go.kenn.io/agentsview/internal/rawderive"
	"go.kenn.io/agentsview/internal/rawsync"
	"go.kenn.io/kit/atomicfile"
)

var atom = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

type Report struct {
	Verified   bool     `json:"verified"`
	Files      int      `json:"files"`
	Tombstones int      `json:"tombstones"`
	Selections []string `json:"selections"`
}

// Restore writes a single chosen source or every current source into a fresh
// directory. Refuse existing destinations and conflicting shared files.
func (s *Store) Restore(ctx context.Context, dest, selection string) (Report, error) {
	var report Report
	revisions, err := s.Catalog(ctx)
	if err != nil {
		return report, err
	}
	selected := make([]Revision, 0)
	for _, r := range revisions {
		if (selection == "" && r.Latest) || r.ID == selection {
			selected = append(selected, r)
		}
	}
	return s.restoreRevisions(ctx, dest, selected)
}

// restoreRevisions accepts only revisions verified by Catalog. Materializations
// and output share a filesystem so the final publish is a single exclusive rename.
func (s *Store) restoreRevisions(ctx context.Context, dest string, selected []Revision) (Report, error) {
	var report Report
	if len(selected) == 0 {
		return report, errors.New("no matching S3 commits")
	}
	if _, err := os.Lstat(dest); !errors.Is(err, os.ErrNotExist) {
		return report, errors.New("restore requires a fresh destination")
	}
	parent := filepath.Dir(dest)
	tmp, err := os.MkdirTemp(parent, ".agentsview-s3-")
	if err != nil {
		return report, err
	}
	defer os.RemoveAll(tmp)
	stage := filepath.Join(tmp, "tree")
	if err = os.Mkdir(stage, 0700); err != nil {
		return report, err
	}
	materializer := rawderive.Materializer{Store: s, BaseDir: tmp, MaxTotalBytes: MaxObjectBytes}
	seen := make(map[string]rawsync.Entry)
	for _, r := range selected {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		m := r.Manifest
		report.Selections = append(report.Selections, r.ID)
		if m.Kind == rawsync.ManifestTombstone {
			report.Tombstones++
			continue
		}
		if !atom.MatchString(string(m.Provider)) || !atom.MatchString(m.ConfiguredRootID) {
			return report, errors.New("invalid provider or root")
		}
		tree, err := materializer.MaterializeEntries(ctx, s.id, m.CapturedAt, m.Entries)
		if err != nil {
			return report, err
		}
		destination := filepath.Join(stage, string(m.Provider), m.ConfiguredRootID)
		err = stageFiles(ctx, tree, destination, m.Entries, seen)
		if err = errors.Join(err, tree.Cleanup()); err != nil {
			return report, fmt.Errorf("staging restore: %w", err)
		}
	}
	if err := ctx.Err(); err != nil {
		return report, err
	}
	if err := atomicfile.RenameNoReplace(stage, dest); err != nil {
		return report, err
	}
	report.Files = len(seen)
	report.Verified = true
	return report, nil
}

// Link only declared files. The materializer may also create temporary SQLite
// sidecars for parsers. A companion shared by two sources must agree exactly.
func stageFiles(ctx context.Context, tree *rawderive.Materialization, dest string, entries []rawsync.Entry, seen map[string]rawsync.Entry) error {
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		src, err := tree.EntryPath(entry.Path)
		if err != nil {
			return err
		}
		path := filepath.Join(dest, filepath.FromSlash(entry.Path))
		if prior, ok := seen[path]; ok {
			if prior.Length != entry.Length || !slices.Equal(prior.Objects, entry.Objects) {
				return errors.New("conflicting shared S3 restore entries")
			}
			continue
		}
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			return err
		}
		if err := os.Link(src, path); err != nil {
			return err
		}
		seen[path] = entry
	}
	return nil
}
