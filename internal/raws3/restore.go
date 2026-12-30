package raws3

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"

	"go.kenn.io/agentsview/internal/ctxio"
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
	err := publishDirectory(ctx, dest, func(stage string) error {
		var err error
		report, err = s.stageRevisions(ctx, stage, selected)
		return err
	})
	report.Verified = err == nil
	return report, err
}

func (s *Store) stageRevisions(ctx context.Context, stage string, selected []Revision) (Report, error) {
	var report Report
	materializer := rawderive.Materializer{Store: s, BaseDir: filepath.Dir(stage), MaxTotalBytes: MaxObjectBytes, SyncFiles: true}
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
	report.Files = len(seen)
	return report, syncRestoreDirs(ctx, stage, atomicfile.SyncDir)
}

func syncRestoreDirs(ctx context.Context, stage string, syncDir func(string) error) error {
	// The files are already synced. Persist their hard links before the
	// directory entries that make each subtree reachable.
	var dirs []string
	err := filepath.WalkDir(stage, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			dirs = append(dirs, path)
		}
		return ctx.Err()
	})
	if err != nil {
		return err
	}
	for _, dir := range slices.Backward(dirs) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := syncDir(dir); err != nil {
			return err
		}
	}
	return nil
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
			if err := checkCompanion(ctx, path, prior, entry); err != nil {
				return err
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

// A fork can capture an appended transcript as one object while the parent
// retains separate chunks. Check the staged bytes against the new boundaries
// without downloading the objects again.
func checkCompanion(ctx context.Context, path string, prior, entry rawsync.Entry) error {
	if prior.Length != entry.Length {
		return errors.New("conflicting shared S3 restore entries")
	}
	if slices.Equal(prior.Objects, entry.Objects) {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return verifyEntryChunks(ctx, f, entry)
}

// A file can span several archived objects. Match their individual boundaries
// rather than comparing a whole-file digest with a single object reference.
func verifyEntryChunks(ctx context.Context, r io.Reader, entry rawsync.Entry) error {
	reader := ctxio.Reader{Context: ctx, Reader: r}
	for _, ref := range entry.Objects {
		digest := sha256.New()
		if _, err := io.CopyN(digest, reader, ref.Length); err != nil {
			return err
		}
		if hex.EncodeToString(digest.Sum(nil)) != ref.SHA256 {
			return errors.New("conflicting shared S3 restore entries")
		}
	}
	return nil
}

// RestoreCurrent rechecks a single chain after Catalog has validated all
// sources and the checkpoint. A new head or a missing ancestor blocks
// removal. Never advance a checkpoint from this partial view.
func (s *Store) RestoreCurrent(ctx context.Context, dest string, rev Revision) (Report, error) {
	if !rev.Latest || rev.ID == "" {
		return Report{}, errors.New("expected a current archive revision")
	}
	prefix := s.commitPrefix(rev.Manifest)
	rows, err := s.listRows(ctx, prefix)
	if err != nil {
		return Report{}, err
	}
	history, err := s.decodeHistory(ctx, rows, prefix, nil)
	if err != nil {
		return Report{}, err
	}
	if len(history) == 0 || history[len(history)-1].ID != rev.ID || history[len(history)-1].Generation != rev.Generation {
		return Report{}, errors.New("archive head changed")
	}
	return s.restoreRevisions(ctx, dest, history[len(history)-1:])
}
