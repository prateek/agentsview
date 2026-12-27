package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/spf13/cobra"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawcheckpoint"
	"go.kenn.io/agentsview/internal/raws3"
	"go.kenn.io/agentsview/internal/rawselection"
	"go.kenn.io/agentsview/internal/rawsync"
)

type rawS3Archive struct {
	*raws3.Store
	modeVerified     bool
	allowFullContent bool
	providers        []string
}

// A bound watcher may capture offline. The serialized worker checks the
// remote mode on its first upload before disclosing any object names.
func (a *rawS3Archive) verifyMode(ctx context.Context) error {
	if !a.modeVerified {
		if err := a.CheckMode(ctx); err != nil {
			return err
		}
		a.modeVerified = true
	}
	return nil
}

func (a *rawS3Archive) CopyObject(ctx context.Context, tenant string, ref rawsync.ObjectRef, dst io.Writer) (rawsync.ObjectInfo, error) {
	if err := a.verifyMode(ctx); err != nil {
		return rawsync.ObjectInfo{}, err
	}
	return a.Store.CopyObject(ctx, tenant, ref, dst)
}

func (a *rawS3Archive) MissingObjects(ctx context.Context, provider parser.AgentType, refs []rawsync.ObjectRef) ([]rawsync.ObjectRef, error) {
	if err := a.verifyMode(ctx); err != nil {
		return nil, err
	}
	return a.Store.MissingObjects(ctx, provider, refs)
}

func newRawS3PushCommand(snapshot bool) *cobra.Command {
	cfg := rawSyncBackfillConfig{BatchSize: defaultRawSyncBackfillBatch, Format: "json"}
	var watch rawSyncWatchConfig
	var strict bool
	cmd := &cobra.Command{
		Args: cobra.NoArgs, SilenceUsage: true,
	}
	flags := cmd.Flags()
	flags.BoolVar(&cfg.AllowFullContent, "allow-full-content", false, rawS3ContentHelp)
	flags.StringVar(&cfg.S3Bucket, "s3-bucket", "", "Dedicated single-writer archive bucket")
	flags.StringArrayVar(&cfg.Providers, "provider", nil, "Local raw capture provider (repeatable)")
	flags.BoolVar(&cfg.AllowInsecureHTTP, "allow-insecure-http", false, "Allow HTTP on loopback for tests")
	if snapshot {
		cmd.Use = "s3-snapshot"
		cmd.Short = "Publish a verified inventory of a complete capture pass"
		flags.BoolVar(&strict, "require-apfs-snapshot", false, "Require all inputs on one mounted read-only APFS snapshot")
		flags.IntVar(&cfg.BatchSize, "batch-size", defaultRawSyncBackfillBatch, "Maximum source and upload work per batch (1-512)")
	} else {
		cmd.Use = "s3-watch"
		cmd.Short = "Push changed local sources to an S3 archive without propagating deletions"
		flags.DurationVar(&watch.Debounce, "debounce", defaultRawSyncDebounce, "Coalesce window for filesystem changes")
		flags.DurationVar(&watch.Interval, "interval", defaultRawSyncAudit, "Bounded full-source audit interval")
		flags.IntVar(&watch.AuditLimit, "audit-limit", defaultRawSyncAuditLimit, "Maximum source work per provider audit (1-512)")
	}
	cmd.RunE = func(cmd *cobra.Command, _ []string) error {
		if cfg.S3Bucket == "" || len(cfg.Providers) == 0 {
			return errors.New("--s3-bucket and at least one --provider are required")
		}
		if !snapshot && (watch.Interval <= 0 || watch.Debounce <= 0 || watch.AuditLimit < 1 || watch.AuditLimit > 512) {
			return errors.New("debounce and interval must be positive and audit-limit must be between 1 and 512")
		}
		ctx, cancel := rawS3Context(cmd.Context())
		defer cancel()
		appCfg, err := config.LoadReadOnlyFor(config.ScopeLocal)
		if err != nil {
			return err
		}
		if err := checkS3Consent(appCfg, cfg.AllowFullContent); err != nil {
			return err
		}
		selected, err := rawselection.Backfill(ctx, appCfg, cfg.Providers)
		if err != nil {
			return err
		}
		cfg.Providers = nil
		for _, item := range selected {
			cfg.Providers = append(cfg.Providers, string(item.Provider.Definition().Type))
		}
		open := raws3.PrepareWatcher
		if snapshot {
			open = raws3.OpenWithKey
		}
		remote, dest, err := openRawS3Using(ctx, cfg.S3Bucket, cfg.AllowInsecureHTTP, open)
		if err != nil {
			return err
		}
		if remote.ReadOnly() {
			return errors.New("S3 capture requires the writer key")
		}
		remote.UseCatalogCache(appCfg.DataDir)
		cfg.Server, cfg.DeviceID, cfg.s3Transport = dest, remote.Identity().DeviceID, remote
		if snapshot {
			cfg.s3Policy = &rawS3Policy{dataDir: appCfg.DataDir, allowFullContent: cfg.AllowFullContent, remote: remote}
			return publishRawS3Snapshot(ctx, cmd.OutOrStdout(), appCfg, cfg, selected, remote, strict)
		}
		conn := rawSyncConnection{
			Server: dest, DeviceID: cfg.DeviceID,
			archive: &rawS3Archive{Store: remote, providers: cfg.Providers, allowFullContent: cfg.AllowFullContent},
		}
		return runRawSyncWatchWithConnection(ctx, appCfg, conn, watch)
	}
	return cmd
}

func publishRawS3Snapshot(ctx context.Context, out io.Writer, appCfg config.Config, cfg rawSyncBackfillConfig, selected []rawselection.BackfillProvider, remote *raws3.Store, strict bool) error {
	// A fresh scan never resumes a different point-in-time view. The outbox
	// still retries any pending generations and reuses unchanged receipts.
	var nonce [16]byte
	rand.Read(nonce[:])
	id := hex.EncodeToString(nonce[:])
	cfg.RunID = "snapshot-" + id
	cfg, err := normalizeRawSyncBackfillConfig(cfg, "")
	if err != nil {
		return err
	}
	index := raws3.Snapshot{ID: id, Providers: cfg.Providers, Consistency: raws3.PerSource}
	var mount string
	if strict {
		mount, err = validateAPFSSnapshot(ctx, selected)
		if err != nil {
			return err
		}
		index.Consistency = raws3.APFSSnapshot
	}
	capture := func(attempt int) ([]string, error) {
		return captureRawS3Inventory(ctx, appCfg, cfg, attempt)
	}
	if strict {
		index.Manifests, err = capture(1)
		if err != nil {
			return err
		}
		current, err := validateAPFSSnapshot(ctx, selected)
		if err != nil {
			return err
		}
		if current != mount {
			return errors.New("APFS snapshot mount changed during capture")
		}
	} else {
		index.Manifests, err = stableRawS3Inventory(capture)
		if err != nil {
			return err
		}
	}
	index.CompletedAt = time.Now().UTC()
	if err := remote.CommitSnapshot(ctx, index, appCfg.DataDir); err != nil {
		return err
	}
	return json.MarshalWrite(out, index)
}

// A second complete scan catches observed changes during live traversal.
// Two agreeing scans cannot prove that a file never changed between reads.
func stableRawS3Inventory(capture func(int) ([]string, error)) ([]string, error) {
	var prior []string
	for attempt := 1; attempt <= 3; attempt++ {
		current, err := capture(attempt)
		if err != nil {
			return nil, err
		}
		if len(current) == 0 {
			return nil, errors.New("empty S3 snapshot inventory")
		}
		slices.Sort(current)
		if slices.Equal(current, prior) {
			return current, nil
		}
		prior = current
	}
	return nil, errors.New("S3 snapshot inventory changed during capture, retry after writes settle")
}

func captureRawS3Inventory(ctx context.Context, appCfg config.Config, cfg rawSyncBackfillConfig, attempt int) ([]string, error) {
	// Each pass must have its own run ID. Reopening a completed run would
	// return that run's receipts without examining a single local file.
	cfg.RunID = fmt.Sprintf("%s-%d", cfg.RunID, attempt)
	if err := runRawSyncBackfillWithConfig(ctx, io.Discard, appCfg, cfg, ""); err != nil {
		return nil, fmt.Errorf("snapshot capture incomplete: %w", err)
	}
	checkpoint, err := rawcheckpoint.OpenReadOnly(ctx, rawSyncCheckpointPath(appCfg.DataDir))
	if err != nil {
		return nil, errors.New("snapshot checkpoint is unavailable")
	}
	defer checkpoint.Close()
	return checkpoint.CompletedBackfillManifests(ctx, cfg.RunID)
}
