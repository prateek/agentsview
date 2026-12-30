package sessionmaterialize

import (
	"context"
	"errors"
	"path"
	"path/filepath"
	"strings"

	"go.kenn.io/agentsview/internal/capture"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/pathutil"
	"go.kenn.io/agentsview/internal/rawderive"
	"go.kenn.io/agentsview/internal/rawsync"
	"go.kenn.io/agentsview/internal/s3reader"
	"go.kenn.io/kit/fsname"
)

// A reader owns the revision referenced by the indexed row. Local files and
// native S3 roots may have the same provider ID but different content.
func materializeS3Archive(ctx context.Context, cfg config.Config, database *db.DB, session *db.Session, cwd string) (Result, error) {
	if database == nil || cfg.ArchiveContent.UsageOnly() {
		return Result{}, errors.New("S3 archive materialization requires a local archive with conversation content")
	}
	var result Result
	err := s3reader.WithRevision(ctx, cfg, database, session, func(rev rawsync.CanonicalManifest, tree *rawderive.Materialization) error {
		var err error
		result, err = installS3Revision(ctx, cfg, session, cwd, rev, tree)
		return err
	})
	if err != nil {
		return Result{}, err
	}
	return result, nil
}

func installS3Revision(ctx context.Context, cfg config.Config, session *db.Session, cwd string, rev rawsync.CanonicalManifest, tree *rawderive.Materialization) (Result, error) {
	machine, id := parser.StripHostPrefix(session.ID)
	if machine != session.Machine || fsname.Check(machine) != nil || fsname.Check(rev.ManifestID) != nil ||
		session.FilePath == nil || string(rev.Manifest.Provider) != session.Agent || !filepath.IsAbs(cfg.DataDir) {
		return Result{}, errors.New("invalid S3 archive session or data directory")
	}
	// The data directory itself may be configured through a symlink. Refuse
	// redirects below it, including links in previously installed homes.
	dataDir, err := pathutil.ResolveAbsolute(cfg.DataDir)
	if err != nil {
		return Result{}, err
	}
	home := filepath.Join(dataDir, "s3-materialized", machine, rev.ManifestID)
	if err := s3reader.CheckIsolation(ctx, cfg, home); err != nil {
		return Result{}, err
	}
	if err := checkArchiveDir(ctx, home); err != nil {
		return Result{}, err
	}
	source := *session.FilePath
	switch rev.Manifest.Provider {
	case parser.AgentClaude:
		if !capture.ValidUUID(id) {
			return Result{}, errors.New("native Claude UUID required for S3 archive materialization")
		}
		var primary string
		for _, entry := range rev.Manifest.Entries {
			if path.Base(entry.Path) == id+".jsonl" && rawderive.SourceKeyEndsWithEntry(rev.Manifest.SourceKey, entry.Path) {
				if primary != "" {
					return Result{}, errors.New("ambiguous archived Claude transcript")
				}
				primary = entry.Path
			}
		}
		name, err := tree.EntryPath(primary)
		if err != nil {
			return Result{}, err
		}
		files, err := readLocalSource(ctx, tree.Root(), name, id, maxSourceBytes)
		if err != nil {
			return Result{}, err
		}
		return installClaude(ctx, session, cwd, source, id, files, home)
	case parser.AgentCodex:
		return installS3Codex(ctx, rev.Manifest, tree, id, cwd, source, home)
	default:
		return Result{}, errors.New("unsupported S3 archive provider")
	}
}

func checkArchiveDir(ctx context.Context, dir string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	resolved, err := pathutil.ResolveAbsolute(dir)
	if err != nil {
		return err
	}
	if resolved != dir {
		return errors.New("linked directory in S3 archive materialization destination")
	}
	return nil
}

func installS3Codex(ctx context.Context, manifest rawsync.Manifest, tree *rawderive.Materialization, id, cwd, source, home string) (Result, error) {
	key, ok := strings.CutPrefix(id, "codex:")
	thread := parser.CodexThreadIDFromSessionKey(key)
	if !ok || !capture.ValidUUID(thread) {
		return Result{}, errors.New("invalid native Codex session identity")
	}
	// Only the pinned page may be selected as newest. Other rollouts in the
	// manifest are available solely to satisfy its history_base chain.
	var primary string
	var ancestors []string
	archived := make(map[string]bool)
	for _, entry := range manifest.Entries {
		name := entry.Path
		rollout := parser.CodexSessionUUIDFromFilename(path.Base(name))
		if rollout == "" {
			continue
		}
		archived[name] = codexArchived("", name)
		if rollout != key {
			ancestors = append(ancestors, name)
			continue
		}
		if primary != "" || manifest.SourceKey != id && !rawderive.SourceKeyEndsWithEntry(manifest.SourceKey, name) {
			return Result{}, errors.New("ambiguous or mismatched archived Codex rollout")
		}
		primary = name
	}
	if primary == "" {
		return Result{}, errSourceUnavailable
	}
	read := func(ctx context.Context, name string, limit int64) ([]byte, error) {
		filename, err := tree.EntryPath(name)
		if err != nil {
			return nil, err
		}
		return readStableFile(ctx, tree.Root(), filename, limit)
	}
	pages, err := codexLineage(ctx, thread, []string{primary}, ancestors, archived, read, nil)
	if err != nil {
		return Result{}, err
	}
	for _, subdir := range []string{"sessions", "archived_sessions"} {
		if err := checkArchiveDir(ctx, filepath.Join(home, subdir)); err != nil {
			return Result{}, err
		}
	}
	return installCodexAt(ctx, cwd, source, thread, pages, filepath.Join(home, "sessions"), home, true)
}
