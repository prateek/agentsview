package main

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawcheckpoint"
	"go.kenn.io/agentsview/internal/rawclient"
	"go.kenn.io/agentsview/internal/rawselection"
	"go.kenn.io/agentsview/internal/rawupload"
	"go.kenn.io/agentsview/internal/rawwatch"
)

const defaultRawSyncBackfillBatch = 128

type rawSyncBackfillConfig struct {
	S3Bucket          string
	s3Transport       rawupload.Transport
	s3Policy          *rawS3Policy
	AllowFullContent  bool
	Server            string
	DeviceID          string
	AllowInsecureHTTP bool
	RunID             string
	Providers         []string
	BatchSize         int
	Format            string
}

func newRawSyncBackfillCommand() *cobra.Command {
	cfg := rawSyncBackfillConfig{BatchSize: defaultRawSyncBackfillBatch, Format: "human"}
	cmd := &cobra.Command{
		Use:   "backfill",
		Short: "Upload a finite snapshot of configured raw session sources",
		Long: "Upload a finite snapshot of configured raw session sources.\n\n" +
			"With --s3-bucket use a dedicated bucket. Set AGENTSVIEW_S3_KEY_FILE for client-side encryption. Otherwise S3 stores plaintext. " +
			"Set AWS_S3_ENDPOINT, AWS_REGION, AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY.\n" +
			"Otherwise the device credential is read from AGENTSVIEW_RAW_SYNC_CREDENTIAL or " +
			"[raw_sync] credential_file; it cannot be passed as an argument.",
		SilenceUsage: true,
		Args:         cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if cmd.Flags().Changed("s3-bucket") && cfg.S3Bucket == "" {
				return errors.New("--s3-bucket cannot be empty")
			}
			cfg.Format = outputFormat(cmd)
			appCfg, err := config.LoadReadOnlyFor(config.ScopeLocal)
			if errors.Is(err, config.ErrRawSyncHostedEnv) || errors.Is(err, config.ErrRawSyncConfig) {
				return fmt.Errorf("raw-sync backfill: %w", err)
			}
			if err != nil {
				return errors.New("raw-sync backfill: configuration could not be loaded")
			}
			var credential string
			if cfg.S3Bucket != "" {
				if cfg.Server != "" || cfg.DeviceID != "" {
					return errors.New("--s3-bucket is incompatible with --server and --device-id")
				}
				if err := checkS3Consent(appCfg, cfg.AllowFullContent); err != nil {
					return err
				}
				store, dest, err := openRawS3(cmd.Context(), cfg.S3Bucket, cfg.AllowInsecureHTTP)
				if err != nil {
					return err
				}
				if store.ReadOnly() {
					return errors.New("S3 backfill requires the writer key")
				}
				store.UseCatalogCache(appCfg.DataDir)
				if os.Getenv(rawS3Checkpoint) != "" {
					// Unchanged members and completed runs may never enter
					// CommitManifest. Honor the external pin on those paths too.
					if _, err := store.Catalog(cmd.Context()); err != nil {
						return errors.New("signed S3 backfill verification failed. Check access and checkpointed generations with s3-list")
					}
				}
				cfg.Server = dest
				cfg.DeviceID = store.Identity().DeviceID
				cfg.s3Transport = &rawS3Push{Transport: store}
				cfg.s3Policy = &rawS3Policy{dataDir: appCfg.DataDir, allowFullContent: cfg.AllowFullContent, remote: store}
			} else {
				if cfg.AllowFullContent {
					return errors.New("--allow-full-content requires --s3-bucket")
				}
				if rawS3EncryptionRequested() {
					return errors.New("encrypted raw-sync backfill requires --s3-bucket")
				}
				conn, err := resolveRawSyncConnection(
					appCfg, cfg.Server, cfg.DeviceID, cfg.AllowInsecureHTTP,
				)
				if err != nil {
					return fmt.Errorf("raw-sync backfill: %w", err)
				}
				cfg.Server = conn.Server
				cfg.DeviceID = conn.DeviceID
				cfg.AllowInsecureHTTP = conn.AllowInsecureHTTP
				credential = conn.Credential
			}
			normalized, err := normalizeRawSyncBackfillConfig(cfg, credential)
			if err != nil {
				return fmt.Errorf("raw-sync backfill: %w", err)
			}
			ctx, stop := signal.NotifyContext(
				cmd.Context(), os.Interrupt, syscall.SIGTERM,
			)
			defer stop()
			return runRawSyncBackfillWithConfig(
				ctx, cmd.OutOrStdout(), appCfg, normalized, credential,
			)
		},
	}
	cmd.Flags().BoolVar(&cfg.AllowFullContent, "allow-full-content", false, rawS3ContentHelp)
	cmd.Flags().StringVar(&cfg.S3Bucket, "s3-bucket", "", "Push to a dedicated bucket (plaintext unless AGENTSVIEW_S3_KEY_FILE is set)")
	cmd.Flags().StringVar(&cfg.Server, "server", "", "Raw-sync server URL (or AGENTSVIEW_RAW_SYNC_URL)")
	cmd.Flags().StringVar(&cfg.DeviceID, "device-id", "", "Provisioned device ID (or AGENTSVIEW_RAW_SYNC_DEVICE_ID)")
	cmd.Flags().BoolVar(&cfg.AllowInsecureHTTP, "allow-insecure-http", false, "Allow HTTP only for a loopback raw-sync server")
	cmd.Flags().StringVar(&cfg.RunID, "run-id", "", "Stable migration run ID")
	cmd.Flags().StringArrayVar(&cfg.Providers, "provider", nil, "Configured provider to backfill (repeatable)")
	cmd.Flags().IntVar(&cfg.BatchSize, "batch-size", defaultRawSyncBackfillBatch, "Maximum source and upload work per batch (1-512)")
	registerFormatFlags(cmd.Flags())
	return cmd
}

func normalizeRawSyncBackfillConfig(
	cfg rawSyncBackfillConfig,
	credential string,
) (rawSyncBackfillConfig, error) {
	connection := rawSyncWatchConfig{
		Server: cfg.Server, DeviceID: cfg.DeviceID,
		AllowInsecureHTTP: cfg.AllowInsecureHTTP,
		Debounce:          time.Second, Interval: time.Second, AuditLimit: 1,
	}
	if cfg.s3Transport == nil {
		if err := validateRawSyncWatchConfig(connection, credential); err != nil {
			return cfg, err
		}
	}
	cfg.Server = strings.TrimRight(strings.TrimSpace(cfg.Server), "/")
	if !validRawSyncBackfillRunID(cfg.RunID) {
		return cfg, errors.New("--run-id must be 1-128 letters, digits, '_' or '-'")
	}
	if cfg.BatchSize < 1 || cfg.BatchSize > 512 {
		return cfg, errors.New("--batch-size must be between 1 and 512")
	}
	cfg.Format = strings.ToLower(strings.TrimSpace(cfg.Format))
	if cfg.Format != "human" && cfg.Format != "json" {
		return cfg, errors.New("--format must be human or json")
	}
	providers := make([]string, 0, len(cfg.Providers))
	for _, value := range cfg.Providers {
		name := strings.ToLower(strings.TrimSpace(value))
		if name == "" || !validRawSyncProviderName(name) {
			return cfg, errors.New("--provider requires a configured provider name")
		}
		providers = append(providers, name)
	}
	if len(providers) == 0 {
		return cfg, errors.New("at least one --provider is required")
	}
	slices.Sort(providers)
	cfg.Providers = slices.Compact(providers)
	return cfg, nil
}

func validRawSyncBackfillRunID(value string) bool {
	if len(value) == 0 || len(value) > 128 {
		return false
	}
	for _, c := range value {
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') &&
			(c < '0' || c > '9') && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

func validRawSyncProviderName(value string) bool {
	for _, c := range value {
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' {
			return false
		}
	}
	return value != ""
}

func runRawSyncBackfill(
	ctx context.Context,
	out io.Writer,
	cfg rawSyncBackfillConfig,
	credential string,
) error {
	appCfg, err := config.LoadReadOnlyFor(config.ScopeLocal)
	if errors.Is(err, config.ErrRawSyncHostedEnv) || errors.Is(err, config.ErrRawSyncConfig) {
		return fmt.Errorf("raw-sync backfill: %w", err)
	}
	if err != nil {
		return errors.New("raw-sync backfill: configuration could not be loaded")
	}
	return runRawSyncBackfillWithConfig(ctx, out, appCfg, cfg, credential)
}

func runRawSyncBackfillWithConfig(
	ctx context.Context,
	out io.Writer,
	appCfg config.Config,
	cfg rawSyncBackfillConfig,
	credential string,
) error {
	archiveOnly, err := archiveModeAfterRecovery(ctx, appCfg)
	if err != nil {
		return err
	}
	if archiveOnly {
		return db.ErrArchiveOnly
	}
	selected, err := rawselection.Backfill(ctx, appCfg, cfg.Providers)
	if err != nil {
		return fmt.Errorf("raw-sync backfill: %w", err)
	}
	store, err := rawcheckpoint.Open(ctx, rawSyncCheckpointPath(appCfg.DataDir))
	if err != nil {
		if errors.Is(err, rawcheckpoint.ErrStoreLocked) {
			return fmt.Errorf("raw-sync backfill: %w", rawSyncStoreLockedError())
		}
		return errors.New("raw-sync backfill: checkpoint could not be opened")
	}
	defer store.Close()
	if err := store.EnsureDevice(ctx, cfg.DeviceID); err != nil {
		return errors.New("raw-sync backfill: device does not match the checkpoint")
	}
	spec, err := rawSyncBackfillSpec(ctx, store, cfg, selected)
	// Rerunning cannot start a run while a root is unavailable, so this exits
	// with an ordinary error instead of the retryable incomplete code.
	if errors.Is(err, rawcheckpoint.ErrConfiguredRootUnavailable) {
		return fmt.Errorf("raw-sync backfill: %w", err)
	}
	if err != nil {
		return rawSyncBackfillResultError(err, false)
	}
	client := cfg.s3Transport
	if client == nil {
		client, err = rawclient.NewClient(rawclient.Config{
			BaseURL: cfg.Server, DeviceID: cfg.DeviceID, Credential: credential,
		})
		if err != nil {
			return errors.New("raw-sync backfill: transport configuration is invalid")
		}
	}
	providers := make([]parser.Provider, 0, len(selected))
	for _, item := range selected {
		providers = append(providers, item.Provider)
	}
	return runRawSyncBackfillAttempt(
		ctx, out, cfg, store, spec, providers, client,
	)
}

func runRawSyncBackfillAttempt(
	ctx context.Context,
	out io.Writer,
	cfg rawSyncBackfillConfig,
	store *rawcheckpoint.Store,
	spec rawcheckpoint.BackfillRunSpec,
	providers []parser.Provider,
	transport rawupload.Transport,
) error {
	capturer, uploader := newRawSyncPipeline(store, transport, cfg.DeviceID, cfg.s3Transport != nil)
	if cfg.s3Policy != nil {
		cfg.s3Policy.bind(store, capturer, uploader)
	}
	progress, runErr := rawwatch.RunBackfill(
		ctx, store, capturer, uploader,
		rawwatch.BackfillOptions{Spec: spec, Providers: providers, BatchSize: cfg.BatchSize},
	)
	progress, runErr = recoverRawSyncBackfillProgress(ctx, store, spec, progress, runErr)
	emitted := progress.RunID != ""
	if emitted {
		var receipts *rawS3Receipts
		if push, ok := transport.(*rawS3Push); ok {
			// Like progress recovery, finish reporting even after a signal.
			reportCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			var err error
			receipts, err = push.receipts(reportCtx, store, progress)
			if err != nil {
				return errors.New("raw-sync backfill: cannot count S3 acknowledgements")
			}
		}
		if err := writeRawSyncBackfillProgress(out, cfg.Format, progress, receipts); err != nil {
			return errors.New("raw-sync backfill: output could not be written")
		}
	}
	if runErr != nil || !progress.Complete {
		return rawSyncBackfillResultError(runErr, emitted)
	}
	return nil
}

func rawSyncBackfillSpec(
	ctx context.Context,
	store *rawcheckpoint.Store,
	cfg rawSyncBackfillConfig,
	selected []rawselection.BackfillProvider,
) (rawcheckpoint.BackfillRunSpec, error) {
	return rawselection.Bind(ctx, store, rawcheckpoint.BackfillRunSpec{
		RunID: cfg.RunID, DeviceID: cfg.DeviceID, Destination: cfg.Server,
	}, selected)
}

func recoverRawSyncBackfillProgress(
	ctx context.Context,
	store *rawcheckpoint.Store,
	spec rawcheckpoint.BackfillRunSpec,
	progress rawcheckpoint.BackfillProgress,
	runErr error,
) (rawcheckpoint.BackfillProgress, error) {
	if progress.RunID != "" || ctx.Err() == nil {
		return progress, runErr
	}
	recovery, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_, err := store.BeginBackfill(recovery, spec)
	if err != nil {
		return progress, err
	}
	if err := store.RecordBackfillFailure(recovery, spec.RunID, "cancelled"); err != nil {
		return progress, rawcheckpoint.ErrBackfillIncomplete
	}
	current, err := store.BackfillProgress(recovery, spec.RunID)
	if err != nil {
		return progress, rawcheckpoint.ErrBackfillIncomplete
	}
	return current, rawcheckpoint.ErrBackfillIncomplete
}

type rawS3Receipts struct {
	Committed []rawS3Commit `json:"committed,omitempty"`
	Fresh     int64         `json:"fresh_acknowledgements"`
	Reused    int64         `json:"reused_acknowledgements"`
}

// RunBackfill has joined the uploader before progress is emitted.
func (p *rawS3Push) receipts(ctx context.Context, store *rawcheckpoint.Store, progress rawcheckpoint.BackfillProgress) (*rawS3Receipts, error) {
	ids := make(map[string]struct{}, len(p.committed))
	for _, commit := range p.committed {
		ids[commit.ManifestID] = struct{}{}
	}
	fresh, err := store.FreshBackfillReceipts(ctx, progress.RunID, ids)
	if err != nil {
		return nil, err
	}
	return &rawS3Receipts{Committed: p.committed, Fresh: fresh, Reused: progress.Acknowledged - fresh}, nil
}

func writeRawSyncBackfillProgress(
	out io.Writer,
	format string,
	progress rawcheckpoint.BackfillProgress,
	receipts *rawS3Receipts,
) error {
	if format == "json" {
		payload, err := json.Marshal(struct {
			rawcheckpoint.BackfillProgress
			*rawS3Receipts
		}{progress, receipts})
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(out, string(payload))
		return err
	}
	state := "incomplete"
	if progress.Complete {
		state = "complete"
	}
	_, err := fmt.Fprintf(
		out, "Backfill %s %s: %d captured, %d acknowledged, %d pending.\n",
		progress.RunID, state, progress.Captured, progress.Acknowledged, progress.Pending,
	)
	if err != nil {
		return err
	}
	if receipts != nil {
		if _, err := fmt.Fprintf(out, "S3 acknowledgements: %d fresh, %d reused from the checkpoint.\n", receipts.Fresh, receipts.Reused); err != nil {
			return err
		}
	}
	switch {
	case progress.Failures[string(rawcheckpoint.GenerationFailureParentReceiptConflict)] > 0:
		_, err = fmt.Fprintln(out, "S3 source history diverged. Preserve the outbox and reconcile the remote head before resuming.")
	case progress.Failures[string(rawcheckpoint.GenerationFailureCatalogFull)] > 0:
		_, err = fmt.Fprintln(out, "S3 catalog is full. Preserve the outbox and rotate to a new bucket and data directory.")
	case progress.Failures[string(rawcheckpoint.GenerationFailureAuthorization)] > 0:
		_, err = fmt.Fprintln(out, "S3 access denied. Check credentials and permissions before retrying.")
	case progress.Failures["rejected"] > 0:
		_, err = fmt.Fprintln(out, "The server rejected a capture; fix the source and start a new run ID.")
	case progress.Failures["capture_lost"] > 0:
		_, err = fmt.Fprintln(out, "A capture was lost before upload; start a new run ID.")
	}
	return err
}

func rawSyncBackfillResultError(cause error, emitted bool) error {
	if cause == nil {
		cause = rawcheckpoint.ErrBackfillIncomplete
	}
	if errors.Is(cause, rawcheckpoint.ErrDestinationMismatch) || errors.Is(cause, rawcheckpoint.ErrDestinationUnknown) {
		return cause
	}
	if errors.Is(cause, rawcheckpoint.ErrBackfillConflict) ||
		errors.Is(cause, rawcheckpoint.ErrDeviceMismatch) ||
		errors.Is(cause, rawcheckpoint.ErrDeviceNotConfigured) {
		return errors.New("raw-sync backfill selection conflicts with durable state")
	}
	err := errors.New("raw-sync backfill incomplete")
	if emitted {
		return withSilentExitCode(err, rawSyncBackfillExitCode)
	}
	return withExitCode(err, rawSyncBackfillExitCode)
}
