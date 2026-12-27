package main

import (
	"context"
	"encoding/json/v2"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"github.com/spf13/cobra"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/nativeevict"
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
		ctx, stop := rawS3Context(cmd.Context())
		defer stop()
		cfg, err := config.LoadReadOnlyFor(config.ScopeLocal)
		if err != nil {
			return err
		}
		journal := nativeevict.Journal(filepath.Join(cfg.DataDir, "s3-native-eviction"))
		if policy.Apply || recoverOnly {
			// Hold the normal writer lock throughout recovery and removal. An
			// S3 watcher must not observe the reversible staging step.
			dbPath := rawSyncCheckpointPath(cfg.DataDir)
			if _, err := os.Stat(dbPath); !recoverOnly && err != nil {
				return errors.New("missing writer checkpoint")
			}
			release, err := rawcheckpoint.LockForRecovery(ctx, dbPath)
			if err != nil {
				return errors.New("cannot lock writer checkpoint, stop other raw uploads first")
			}
			defer func() { _ = release() }()
			if err := journal.Prepare(ctx, recoverOnly); err != nil {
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
		defer checkpoint.Close()
		if err := checkpoint.CheckDestination(ctx, dest); err != nil {
			return err
		}
		revs, err := store.Catalog(ctx)
		if err != nil {
			return err
		}
		selector, err := nativeevict.NewSelector(ctx, checkpoint, store.Identity().DeviceID, revs)
		if err != nil {
			return err
		}
		scan := func(ctx context.Context, target string) ([]nativeCandidate, error) {
			return selectNativeFiles(ctx, cfg, providers, selector, target)
		}
		candidates, err := scan(ctx, "")
		if err != nil {
			return err
		}
		results, err := nativeevict.Run(ctx, store, journal, policy, manifest, candidates, scan)
		return printCacheResults(cmd, results, err)
	}
	return cmd
}
