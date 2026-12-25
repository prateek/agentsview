package main

import (
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"time"

	"github.com/spf13/cobra"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/ctxio"
	"go.kenn.io/agentsview/internal/rawcheckpoint"
	"go.kenn.io/agentsview/internal/raws3"
)

func newRawS3EvictNative() *cobra.Command {
	var bucket, manifest string
	var insecure, recoverOnly bool
	var providers []string
	var policy raws3.Retention
	cmd := &cobra.Command{
		Use: "s3-evict-native", Args: cobra.NoArgs, SilenceUsage: true,
		Short: "Preview removal of independently recoverable standalone Claude or Codex transcripts on local APFS",
		Long: "Stop the agent and S3 watcher first. Preview by default. Only --apply can remove eligible original files. " +
			"Use separate verifier credentials and a reader or recovery key for encrypted archives. " +
			"Run --recover alone after interruption to recover any detached file before another apply.",
	}
	flags := cmd.Flags()
	flags.StringVar(&bucket, "s3-bucket", "", "Writer's archive bucket")
	flags.BoolVar(&insecure, "allow-insecure-http", false, "Allow HTTP on loopback for tests")
	flags.StringArrayVar(&providers, "provider", nil, "Configured claude or codex source (repeatable)")
	flags.StringVar(&manifest, "manifest", "", "Only this exact current manifest")
	flags.DurationVar(&policy.OlderThan, "older-than", 720*time.Hour, "Minimum file age and inactivity")
	flags.StringArrayVar(&policy.Keep, "keep", nil, "Retain this current manifest (repeatable)")
	flags.BoolVar(&policy.Apply, "apply", false, "Remove eligible local originals")
	flags.BoolVar(&recoverOnly, "recover", false, "Reconcile an interrupted local removal, without contacting storage")
	cmd.MarkFlagsMutuallyExclusive("recover", "apply")
	cmd.RunE = func(cmd *cobra.Command, _ []string) error {
		if runtime.GOOS != "darwin" {
			return errors.New("native eviction requires local APFS on macOS")
		}
		if !recoverOnly && (bucket == "" || len(providers) == 0 || policy.OlderThan <= 0 || flags.Changed("manifest") && manifest == "") {
			return errors.New("provide --s3-bucket, --provider, a positive age and a nonempty selection")
		}
		ctx := cmd.Context()
		cfg, err := config.LoadReadOnlyFor(config.ScopeLocal)
		if err != nil {
			return err
		}
		journal := nativeJournal(filepath.Join(cfg.DataDir, "s3-native-eviction"))
		if policy.Apply || recoverOnly {
			// Hold the normal writer lock throughout recovery and removal. An
			// S3 watcher must not observe the reversible staging step.
			dbPath := rawSyncCheckpointPath(cfg.DataDir)
			if _, err := os.Stat(dbPath); err != nil {
				return errors.New("missing writer checkpoint")
			}
			writer, err := rawcheckpoint.Open(ctx, dbPath)
			if err != nil {
				return errors.New("cannot lock writer checkpoint, stop other raw uploads first")
			}
			defer writer.Close()
			if err := journal.prepare(ctx, recoverOnly); err != nil {
				return err
			}
			if recoverOnly {
				return json.MarshalWrite(cmd.OutOrStdout(), map[string]bool{"reconciled": true})
			}
		}
		store, dest, err := openRawS3Verifier(ctx, bucket, insecure)
		if err != nil {
			return err
		}
		checkpoint, err := rawcheckpoint.OpenReadOnly(ctx, rawSyncCheckpointPath(cfg.DataDir))
		if err != nil {
			return errors.New("missing original raw writer checkpoint")
		}
		if err := errors.Join(checkpoint.CheckDestination(ctx, dest), checkpoint.Close()); err != nil {
			return err
		}
		revs, err := store.Catalog(ctx)
		if err != nil {
			return err
		}
		scan := func() ([]nativeCandidate, error) {
			return selectNativeFiles(ctx, cfg, providers, store.Identity().DeviceID, revs)
		}
		candidates, err := scan()
		if err != nil {
			return err
		}
		return runNativeEviction(ctx, cmd, store, journal, policy, manifest, candidates, scan)
	}
	return cmd
}

func runNativeEviction(ctx context.Context, cmd *cobra.Command, store *raws3.Store, journal nativeJournal,
	policy raws3.Retention, manifest string, candidates []nativeCandidate, scan func() ([]nativeCandidate, error)) error {
	requested := slices.Clone(policy.Keep)
	if manifest != "" {
		requested = append(requested, manifest)
	}
	for _, id := range requested {
		if id == "" || !slices.ContainsFunc(candidates, func(c nativeCandidate) bool { return c.Revision.ID == id }) {
			return errors.New("requested manifest must match a current local source")
		}
	}
	before := time.Now().Add(-policy.OlderThan)
	results := []raws3.CacheResult{}
	var incomplete error
	for _, c := range candidates {
		if err := ctx.Err(); err != nil {
			return printCacheResults(cmd, results, err)
		}
		if manifest != "" && c.Revision.ID != manifest {
			continue
		}
		row := raws3.CacheResult{ManifestID: c.Revision.ID, Action: "deferred", Reason: c.Reason}
		if slices.Contains(policy.Keep, c.Revision.ID) {
			row.Action = "kept"
			row.Reason = "retention policy"
		}
		if row.Reason != "" {
			results = append(results, row)
			continue
		}
		row.Bytes = c.Revision.Manifest.Entries[0].Length
		// Avoid recovering recent or obviously changed sources. The detached
		// descriptor is checked independently before any removal.
		info, err := os.Lstat(c.Path)
		if err != nil || !info.Mode().IsRegular() || info.Size() != row.Bytes || !info.ModTime().Before(before) {
			row.Reason = "recent or changed source"
			results = append(results, row)
			continue
		}
		digest, err := nativeRecoveryDigest(ctx, store, c.Revision)
		if err != nil {
			row.Reason = "independent recovery failed"
			incomplete = errors.New("one or more native sources failed recovery")
			results = append(results, row)
			continue
		}
		if !policy.Apply {
			row.Action, err = detachNative(ctx, c.Path, "", digest, before, false)
			if err != nil {
				row.Reason = err.Error()
			}
			results = append(results, row)
			continue
		}
		// A new conversation can introduce a dependency while a recovery
		// is in progress. Re-evaluate before each move.
		current, err := scan()
		if err != nil {
			return printCacheResults(cmd, results, err)
		}
		if !slices.ContainsFunc(current, func(now nativeCandidate) bool {
			return now.Reason == "" && now.Path == c.Path && now.Revision.ID == c.Revision.ID
		}) {
			row.Reason = "source or dependency changed during verification"
		} else if err := journal.apply(ctx, c, digest, before, &row); err != nil {
			return printCacheResults(cmd, append(results, row), err)
		}
		results = append(results, row)
	}
	return printCacheResults(cmd, results, errors.Join(ctx.Err(), incomplete))
}

// Recover from the reader's catalog into fresh private storage. The digest
// covers the reconstructed file, which can span many archive objects.
func nativeRecoveryDigest(ctx context.Context, store *raws3.Store, rev raws3.Revision) (digest [32]byte, resultErr error) {
	base, err := os.MkdirTemp("", "agentsview-recovery-*")
	if err != nil {
		return digest, err
	}
	defer func() { resultErr = errors.Join(resultErr, os.RemoveAll(base)) }()
	dest := filepath.Join(base, "tree")
	report, err := store.Restore(ctx, dest, rev.ID)
	if err != nil {
		return digest, err
	}
	m := rev.Manifest
	if !report.Verified || report.Files != 1 || !slices.Equal(report.Selections, []string{rev.ID}) || len(m.Entries) != 1 {
		return digest, errors.New("expected one verified native transcript")
	}
	entry := m.Entries[0]
	path := filepath.Join(dest, string(m.Provider), m.ConfiguredRootID, filepath.FromSlash(entry.Path))
	f, err := os.Open(path)
	if err != nil {
		return digest, err
	}
	h := sha256.New()
	n, err := io.Copy(h, ctxio.Reader{Context: ctx, Reader: f})
	if err = errors.Join(err, f.Close()); err != nil {
		return digest, err
	}
	if n != entry.Length {
		return digest, io.ErrUnexpectedEOF
	}
	return [32]byte(h.Sum(nil)), nil
}
