package main

import (
	"context"
	"errors"
	"io"
	"os"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawcapture"
	"go.kenn.io/agentsview/internal/rawcheckpoint"
	"go.kenn.io/agentsview/internal/rawderive"
	"go.kenn.io/agentsview/internal/raws3"
	"go.kenn.io/agentsview/internal/rawsync"
	"go.kenn.io/agentsview/internal/rawupload"
	"go.kenn.io/agentsview/internal/s3reader"
	syncer "go.kenn.io/agentsview/internal/sync"
)

const rawS3ContentHelp = "Allow S3 to store original transcripts and tool results omitted by local storage settings"

var errS3Policy = errors.New("local privacy policy denied or could not verify the entire S3 source")

func checkS3Consent(cfg config.Config, allow bool) error {
	if !allow && (cfg.ArchiveContent.OmitsToolContent() || cfg.ToolResultImages == config.ToolResultImagesDrop || len(cfg.ResultContentBlockedCategories) > 0) {
		return errors.New("S3 archives originals, including prompts and tool results that local settings may omit. Review the selected providers and use --allow-full-content to consent. Session exclusions and workspace filters still apply")
	}
	return nil
}

type rawS3Policy struct {
	local            db.CapturePolicy
	dataDir          string
	allowFullContent bool
	remote           interface {
		rawderive.ObjectStore
		Identity() rawsync.AuthIdentity
	}
}

func (p *rawS3Policy) bind(store *rawcheckpoint.Store, c *rawcapture.Capturer, u *rawupload.Uploader) {
	p.local.ArchiveMarker = rawSyncCheckpointPath(p.dataDir) + ".archive-required"
	c.Authorize = func(ctx context.Context, m rawsync.Manifest, files *rawcapture.CapturedFiles) error {
		return p.authorize(ctx, store, m, files)
	}
	u.Authorize = func(ctx context.Context, m rawsync.Manifest) error {
		return p.authorize(ctx, store, m, queuedPolicyObjects{store, p.remote})
	}
}

// Reload on each boundary. Watchers can outlive an edit to the content or
// workspace policy, and the outbox can outlive both the file and the process.
func (p *rawS3Policy) authorize(ctx context.Context, store *rawcheckpoint.Store, m rawsync.Manifest, objects rawderive.ObjectStore) error {
	cfg, err := config.LoadReadOnlyFor(config.ScopeLocal)
	if err != nil || cfg.DataDir != p.dataDir {
		return errS3Policy
	}
	if err := checkS3Consent(cfg, p.allowFullContent); err != nil {
		return err
	}
	root, err := store.CaptureRootPath(ctx, m.Provider, m.ConfiguredRootID)
	if err != nil {
		return errS3Policy
	}
	if err = s3reader.CheckCaptureRoots(ctx, cfg.DataDir, []string{root}); err != nil {
		return err
	}
	for _, entry := range m.Entries {
		if err := s3reader.CheckCapturePath(entry.Path); err != nil {
			return err
		}
	}
	filtered, err := p.local.Blocked(ctx, cfg.DBPath, nil)
	if err != nil {
		return errS3Policy
	}
	if !filtered && len(cfg.SyncIncludeCwdPrefixes) == 0 {
		return nil
	}

	verified, err := rawsync.ValidateAndCanonicalize(p.remote.Identity(), m, rawsync.DefaultManifestLimits())
	if err != nil {
		return errS3Policy
	}
	materializer := rawderive.Materializer{Store: objects, BaseDir: cfg.DataDir, MaxTotalBytes: raws3.MaxObjectBytes}
	tree, err := materializer.Materialize(ctx, verified)
	if errors.Is(err, rawcapture.ErrSourceChanged) {
		return rawcapture.ErrSourceChanged
	}
	if err != nil {
		return errS3Policy
	}
	err = p.checkMembers(ctx, cfg, verified, tree)
	if cleanupErr := tree.Cleanup(); cleanupErr != nil {
		return errors.New("could not remove temporary S3 privacy check files")
	}
	return err
}

func (p *rawS3Policy) checkMembers(ctx context.Context, cfg config.Config, m rawsync.CanonicalManifest, tree *rawderive.Materialization) error {
	dispatch, err := rawderive.NewProviderParser(parser.ProviderFactories(), m.Identity.DeviceID)
	if err != nil {
		return errS3Policy
	}
	members, err := dispatch.CaptureMembers(ctx, m, tree)
	if err != nil {
		return errS3Policy
	}
	ids := make([]string, 0, len(members))
	for _, member := range members {
		if !syncer.CaptureAllowsCwd(cfg.SyncIncludeCwdPrefixes, member.Cwd) {
			return errS3Policy
		}
		ids = append(ids, member.ID)
	}
	blocked, err := p.local.Blocked(ctx, cfg.DBPath, ids)
	if err != nil || blocked {
		return errS3Policy
	}
	return nil
}

// A queued append can reference prefixes already acknowledged and reclaimed
// locally. Recover exactly those objects using the bound reader, never a
// mutable live transcript at the old path.
type queuedPolicyObjects struct {
	store  *rawcheckpoint.Store
	remote rawderive.ObjectStore
}

func (q queuedPolicyObjects) CopyObject(ctx context.Context, tenant string, ref rawsync.ObjectRef, dst io.Writer) (rawsync.ObjectInfo, error) {
	f, err := os.Open(q.store.ObjectPath(ref))
	if errors.Is(err, os.ErrNotExist) {
		return q.remote.CopyObject(ctx, tenant, ref, dst)
	}
	if err != nil {
		return rawsync.ObjectInfo{}, err
	}
	defer f.Close()
	return rawcapture.CopyVerifiedObject(ctx, ref, f, dst)
}
