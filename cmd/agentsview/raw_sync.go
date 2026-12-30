package main

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawcapture"
	"go.kenn.io/agentsview/internal/rawcheckpoint"
	"go.kenn.io/agentsview/internal/rawclient"
	"go.kenn.io/agentsview/internal/raws3"
	"go.kenn.io/agentsview/internal/rawselection"
	"go.kenn.io/agentsview/internal/rawupload"
	"go.kenn.io/agentsview/internal/rawwatch"
	syncpkg "go.kenn.io/agentsview/internal/sync"
)

const (
	defaultRawSyncDebounce   = 2 * time.Second
	defaultRawSyncAudit      = 15 * time.Minute
	defaultRawSyncRetry      = time.Minute
	defaultRawSyncAuditLimit = 128
)

var errNoRawCaptureProviders = errors.New("no configured provider supports raw capture")

type rawSyncWatchConfig struct {
	Server            string
	DeviceID          string
	AllowInsecureHTTP bool
	Debounce          time.Duration
	Interval          time.Duration
	AuditLimit        int
}

type rawSyncRootRegistrar interface {
	RegisterRoots([]syncpkg.WatchRoot, int) []syncpkg.RecursiveWatchResult
}

type rawSyncLoopWorker interface {
	AuditAll(context.Context) error
	Drain(context.Context) error
}

func newRawSyncCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:          "raw-sync",
		Short:        "Capture and upload provider-owned raw session sources",
		Long:         "Capture and upload provider-owned source artifacts to a raw-sync server or a dedicated S3 archive, keeping durable local progress.",
		GroupID:      groupData,
		SilenceUsage: true,
		Args:         cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return cmd.Help()
		},
	}
	cmd.AddCommand(newRawSyncWatchCommand())
	cmd.AddCommand(newRawSyncBackfillCommand(), newRawS3Read(false), newRawS3Read(true))
	cmd.AddCommand(newRawS3Keygen(), newRawS3Protect(), newRawS3ReaderCommand(false), newRawS3ReaderCommand(true))
	cmd.AddCommand(newRawS3Cache(false), newRawS3Cache(true), newRawS3EvictNative())
	cmd.AddCommand(newRawS3PushCommand(false), newRawS3PushCommand(true))
	cmd.AddCommand(newRawSyncStatusCommand())
	cmd.AddCommand(newRawSyncCleanUploadsCommand())
	cmd.AddCommand(newRawSyncServerStatusCommand())
	return cmd
}

func newRawSyncWatchCommand() *cobra.Command {
	cfg := rawSyncWatchConfig{}
	cmd := &cobra.Command{
		Use:   "watch",
		Short: "Continuously capture and upload raw session sources",
		Long: "Continuously capture and upload raw session sources.\n\n" +
			"The device credential is read from AGENTSVIEW_RAW_SYNC_CREDENTIAL or " +
			"[raw_sync] credential_file; it cannot be passed as an argument.",
		SilenceUsage: true,
		Args:         cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx, stop := signal.NotifyContext(
				cmd.Context(), os.Interrupt, syscall.SIGTERM,
			)
			defer stop()
			if rawS3EncryptionRequested() {
				return errors.New("hosted raw-sync watch cannot encrypt S3 archives")
			}
			if err := runRawSyncWatch(ctx, cfg); err != nil {
				return fmt.Errorf("raw-sync watch: %w", err)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&cfg.Server, "server", "", "Raw-sync server URL (or AGENTSVIEW_RAW_SYNC_URL)")
	cmd.Flags().StringVar(&cfg.DeviceID, "device-id", "", "Provisioned device ID (or AGENTSVIEW_RAW_SYNC_DEVICE_ID)")
	cmd.Flags().BoolVar(&cfg.AllowInsecureHTTP, "allow-insecure-http", false, "Allow HTTP only for a loopback raw-sync server")
	cmd.Flags().DurationVar(&cfg.Debounce, "debounce", defaultRawSyncDebounce, "Coalesce window for filesystem changes")
	cmd.Flags().DurationVar(&cfg.Interval, "interval", defaultRawSyncAudit, "Bounded full-source audit interval")
	cmd.Flags().IntVar(&cfg.AuditLimit, "audit-limit", defaultRawSyncAuditLimit, "Maximum source work per provider audit")
	return cmd
}

func newRawSyncStatusCommand() *cobra.Command {
	return &cobra.Command{
		Use:          "status",
		Short:        "Show durable laptop raw-sync status",
		SilenceUsage: true,
		Args:         cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if err := runRawSyncStatus(cmd.Context(), cmd.OutOrStdout()); err != nil {
				return fmt.Errorf("raw-sync status: %w", err)
			}
			return nil
		},
	}
}

type rawSyncConnection struct {
	archive           *rawS3Archive
	Server            string
	DeviceID          string
	Credential        string
	AllowInsecureHTTP bool
}

type rawSyncRuntime struct {
	store     *rawcheckpoint.Store
	auditor   *rawwatch.Auditor
	worker    *rawwatch.Worker
	providers []parser.Provider
	roots     []syncpkg.WatchRoot
}

func (r *rawSyncRuntime) Close() error {
	if r == nil {
		return nil
	}
	if r.auditor != nil {
		r.auditor.Close()
	}
	if r.store == nil {
		return nil
	}
	return r.store.Close()
}

func resolveRawSyncConnection(
	appCfg config.Config,
	flagServer, flagDeviceID string,
	flagAllowInsecure bool,
) (rawSyncConnection, error) {
	conn := rawSyncConnection{
		Server: firstNonempty(
			flagServer, os.Getenv("AGENTSVIEW_RAW_SYNC_URL"), appCfg.RawSync.Server,
		),
		DeviceID: firstNonempty(
			flagDeviceID, os.Getenv("AGENTSVIEW_RAW_SYNC_DEVICE_ID"), appCfg.RawSync.DeviceID,
		),
		AllowInsecureHTTP: flagAllowInsecure || appCfg.RawSync.AllowInsecureHTTP,
	}
	credential, err := appCfg.RawSync.ResolveCredential()
	if err != nil {
		return rawSyncConnection{}, err
	}
	conn.Credential = credential
	if err := validateRawSyncConnection(
		conn.Server, conn.DeviceID, conn.Credential, conn.AllowInsecureHTTP,
	); err != nil {
		return rawSyncConnection{}, err
	}
	return conn, nil
}

// Watch and finite backfills use the same destination limits, including for
// generations already in the checkpoint when the process starts.
func newRawSyncPipeline(
	store *rawcheckpoint.Store, client rawupload.Transport, deviceID string, archive bool,
) (*rawcapture.Capturer, *rawupload.Uploader) {
	capturer := rawcapture.New(store)
	uploader := rawupload.New(store, client, deviceID)
	if archive {
		capturer.MaxSourceBytes = raws3.MaxObjectBytes
		uploader.ValidateEntries = raws3.CheckSourceSize
	}
	return capturer, uploader
}

func openRawSyncRuntime(
	ctx context.Context,
	appCfg config.Config,
	conn rawSyncConnection,
	auditLimit int,
) (*rawSyncRuntime, error) {
	var selected []string
	if conn.archive != nil {
		selected = conn.archive.providers
	}
	providers, roots, err := rawselection.Watch(ctx, appCfg, selected...)
	if err != nil {
		return nil, err
	}
	if len(providers) == 0 {
		return nil, errNoRawCaptureProviders
	}
	checkpointPath := rawSyncCheckpointPath(appCfg.DataDir)
	store, err := rawcheckpoint.Open(ctx, checkpointPath)
	if err != nil {
		return nil, err
	}
	if conn.archive != nil {
		err = store.CheckDestination(ctx, conn.Server)
		if errors.Is(err, rawcheckpoint.ErrDestinationUnknown) {
			err = conn.archive.verifyMode(ctx)
		}
		if err != nil {
			_ = store.Close()
			return nil, err
		}
	}
	if err := store.EnsureDevice(ctx, conn.DeviceID); err != nil {
		_ = store.Close()
		return nil, err
	}
	if err := store.EnsureDestination(ctx, conn.Server); err != nil {
		_ = store.Close()
		return nil, err
	}
	var client rawupload.Transport
	newAuditor := rawwatch.NewAuditor
	if conn.archive != nil {
		client = conn.archive
		newAuditor = rawwatch.NewArchiveAuditor
	} else {
		client, err = rawclient.NewClient(rawclient.Config{
			BaseURL: conn.Server, DeviceID: conn.DeviceID, Credential: conn.Credential,
		})
		if err != nil {
			_ = store.Close()
			return nil, err
		}
	}
	capturer, uploader := newRawSyncPipeline(store, client, conn.DeviceID, conn.archive != nil)
	if conn.archive != nil {
		policy := rawS3Policy{dataDir: appCfg.DataDir, allowFullContent: conn.archive.allowFullContent, remote: conn.archive}
		policy.bind(store, capturer, uploader)
	}
	auditor := newAuditor(store, capturer, auditLimit)
	worker := rawwatch.NewWorker(providers, capturer, auditor, uploader)
	return &rawSyncRuntime{
		store:     store,
		auditor:   auditor,
		worker:    worker,
		providers: providers,
		roots:     roots,
	}, nil
}

// classifyDaemonRawSyncConfigError maps connection/credential config errors to
// safe, path-free messages for daemon status, HTTP API, and logs.
func classifyDaemonRawSyncConfigError(err error) string {
	if errors.Is(err, config.ErrRawSyncCredentialFile) {
		return "credential_file is unreadable or not owner-only (0600)"
	}
	return err.Error()
}

func rawSyncStoreLockedError() error {
	return fmt.Errorf("%w: another raw-sync process (such as the daemon with [raw_sync] upload = true) holds the checkpoint lock; stop the daemon, or set upload = false and restart it, first", rawcheckpoint.ErrStoreLocked)
}

func rawSyncErrorSuffix(err error) string {
	if errors.Is(err, errS3Policy) {
		return ": " + errS3Policy.Error()
	}
	reason := rawwatch.ClassifyError(err)
	if reason == "" {
		return ""
	}
	return ": " + reason
}

func runRawSyncWatch(ctx context.Context, watchCfg rawSyncWatchConfig) error {
	appCfg, err := config.LoadReadOnlyFor(config.ScopeLocal)
	if err != nil {
		return err
	}
	conn, err := resolveRawSyncConnection(
		appCfg, watchCfg.Server, watchCfg.DeviceID, watchCfg.AllowInsecureHTTP,
	)
	if err != nil {
		return err
	}
	watchCfg.Server = conn.Server
	watchCfg.DeviceID = conn.DeviceID
	watchCfg.AllowInsecureHTTP = conn.AllowInsecureHTTP
	if err := validateRawSyncWatchConfig(watchCfg, conn.Credential); err != nil {
		return err
	}
	return runRawSyncWatchWithConnection(ctx, appCfg, conn, watchCfg)
}

func runRawSyncWatchWithConnection(ctx context.Context, appCfg config.Config, conn rawSyncConnection, watchCfg rawSyncWatchConfig) error {
	archiveOnly, err := archiveModeAfterRecovery(ctx, appCfg)
	if err != nil {
		return err
	}
	if archiveOnly {
		return db.ErrArchiveOnly
	}
	rt, err := openRawSyncRuntime(ctx, appCfg, conn, watchCfg.AuditLimit)
	if err != nil {
		if errors.Is(err, rawcheckpoint.ErrStoreLocked) {
			return rawSyncStoreLockedError()
		}
		return err
	}
	defer rt.Close()
	watcher, err := syncpkg.NewWatcherWithCallback(
		watchCfg.Debounce,
		watchCfg.Debounce,
		rawSyncWatchCallback(rt.worker.HandleBatch),
		appCfg.WatchExcludePatterns,
		syncpkg.WatcherOptions{},
	)
	if err != nil {
		return err
	}
	defer watcher.Stop()
	pendingRoots, uncovered := registerRawSyncRoots(watcher, rt.roots)
	if uncovered != 0 {
		log.Printf("warning: raw-sync watcher has %d uncovered roots; registration retry and periodic audit remain active", uncovered)
	}
	if err := watcher.StartCollecting(); err != nil {
		return err
	}
	if err := rt.worker.AuditAll(ctx); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		log.Printf("warning: initial raw-sync audit failed%s; periodic repair remains active", rawSyncErrorSuffix(err))
	}
	watcher.OpenDispatch()
	refreshRoots := func() error {
		var err error
		pendingRoots, err = refreshRawSyncRoots(watcher, pendingRoots)
		return err
	}
	return runRawSyncLoop(
		ctx, rt.worker, watchCfg.Interval, defaultRawSyncRetry, refreshRoots,
	)
}

func runRawSyncLoop(
	ctx context.Context,
	worker rawSyncLoopWorker,
	auditInterval time.Duration,
	retryInterval time.Duration,
	refreshRoots func() error,
) error {
	audit := time.NewTicker(auditInterval)
	retry := time.NewTicker(retryInterval)
	defer audit.Stop()
	defer retry.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-audit.C:
			if err := worker.AuditAll(ctx); err != nil && ctx.Err() == nil {
				log.Printf("warning: raw-sync audit failed%s", rawSyncErrorSuffix(err))
			}
		case <-retry.C:
			if refreshRoots != nil {
				if err := refreshRoots(); err != nil && ctx.Err() == nil {
					log.Printf("warning: raw-sync watcher registration retry failed%s", rawSyncErrorSuffix(err))
				}
			}
			if err := worker.Drain(ctx); err != nil && ctx.Err() == nil {
				log.Printf("warning: raw-sync upload retry failed%s", rawSyncErrorSuffix(err))
			}
		}
	}
}

func registerRawSyncRoots(
	registrar rawSyncRootRegistrar,
	roots []syncpkg.WatchRoot,
) ([]syncpkg.WatchRoot, int) {
	pending := make([]syncpkg.WatchRoot, 0, len(roots))
	results := registrar.RegisterRoots(roots, recursiveWatchBudget)
	for i, root := range roots {
		if i >= len(results) ||
			(!results[i].MissingRootLifecycleOwned &&
				(!root.Exists || rawSyncRootUncovered(results[i]))) {
			pending = append(pending, root)
		}
	}
	return pending, len(pending)
}

func rawSyncRootUncovered(result syncpkg.RecursiveWatchResult) bool {
	return result.Err != nil || result.Unwatched != 0 ||
		result.BudgetExhausted || result.ResourceExhausted || result.Watched == 0
}

func refreshRawSyncRoots(
	registrar rawSyncRootRegistrar,
	pending []syncpkg.WatchRoot,
) ([]syncpkg.WatchRoot, error) {
	var ready []syncpkg.WatchRoot
	remaining := make([]syncpkg.WatchRoot, 0, len(pending))
	var errs []error
	for _, root := range pending {
		info, err := os.Stat(root.Path)
		switch {
		case errors.Is(err, os.ErrNotExist):
			remaining = append(remaining, root)
		case err != nil:
			remaining = append(remaining, root)
			errs = append(errs, fmt.Errorf("inspect pending watch root: %w", err))
		case !info.IsDir():
			remaining = append(remaining, root)
		default:
			root.Exists = true
			ready = append(ready, root)
		}
	}
	failed, _ := registerRawSyncRoots(registrar, ready)
	remaining = append(remaining, failed...)
	return remaining, errors.Join(errs...)
}

func validateRawSyncWatchConfig(cfg rawSyncWatchConfig, credential string) error {
	if err := validateRawSyncConnection(
		cfg.Server, cfg.DeviceID, credential, cfg.AllowInsecureHTTP,
	); err != nil {
		return err
	}
	if cfg.Debounce <= 0 || cfg.Interval <= 0 || cfg.AuditLimit <= 0 {
		return errors.New("debounce, interval, and audit-limit must be positive")
	}
	return nil
}

func validateRawSyncConnection(
	server, deviceID, credential string,
	allowInsecureHTTP bool,
) error {
	if strings.TrimSpace(server) == "" {
		return errors.New("[raw_sync] server, --server or AGENTSVIEW_RAW_SYNC_URL is required")
	}
	parsed, err := url.Parse(server)
	if err != nil || parsed.Host == "" ||
		(parsed.Scheme != "http" && parsed.Scheme != "https") {
		return errors.New("raw-sync server URL is invalid")
	}
	if parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return errors.New("raw-sync server URL must not contain credentials")
	}
	if parsed.Scheme == "http" {
		if !allowInsecureHTTP {
			return errors.New("raw-sync server URL must use HTTPS")
		}
		if !rawSyncLoopbackHost(parsed.Hostname()) {
			return errors.New("insecure raw-sync HTTP is limited to loopback")
		}
	}
	if strings.TrimSpace(deviceID) == "" {
		return errors.New("[raw_sync] device_id, --device-id or AGENTSVIEW_RAW_SYNC_DEVICE_ID is required")
	}
	if credential == "" {
		return errors.New("[raw_sync] credential_file or AGENTSVIEW_RAW_SYNC_CREDENTIAL is required")
	}
	return nil
}

func rawSyncLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

type rawSyncWatchError struct {
	retry  syncpkg.WatchBatch
	reason string
}

func (e *rawSyncWatchError) Error() string {
	if e.reason != "" {
		return "raw-sync watcher work failed: " + e.reason
	}
	return "raw-sync watcher work failed"
}

func (e *rawSyncWatchError) WatchRetryBatch() syncpkg.WatchBatch {
	retry := e.retry
	retry.Paths = append([]string(nil), retry.Paths...)
	retry.ReconcileRoots = append([]string(nil), retry.ReconcileRoots...)
	return retry
}

func rawSyncWatchRetryBatch(batch syncpkg.WatchBatch) syncpkg.WatchBatch {
	if batch.FullSync || len(batch.Renames) != 0 {
		return syncpkg.WatchBatch{FullSync: true, LostEvents: batch.LostEvents}
	}
	return syncpkg.WatchBatch{
		Paths:          append([]string(nil), batch.Paths...),
		ReconcileRoots: append([]string(nil), batch.ReconcileRoots...),
		LostEvents:     batch.LostEvents,
	}
}

func rawSyncWatchCallback(
	handle func(context.Context, syncpkg.WatchBatch) error,
) func(context.Context, syncpkg.WatchBatch) error {
	return func(ctx context.Context, batch syncpkg.WatchBatch) error {
		if err := handle(ctx, batch); err != nil {
			return &rawSyncWatchError{
				retry:  rawSyncWatchRetryBatch(batch),
				reason: rawwatch.ClassifyError(err),
			}
		}
		return nil
	}
}

func runRawSyncStatus(ctx context.Context, out io.Writer) error {
	cfg, err := config.LoadReadOnlyFor(config.ScopeLocal)
	if err != nil {
		return err
	}
	report := struct {
		rawcheckpoint.ClientStatus
		UnsupportedEnabledProviders []string `json:"unsupported_enabled_providers,omitempty"`
	}{UnsupportedEnabledProviders: unsupportedRawSyncProviders(cfg)}
	path := rawSyncCheckpointPath(cfg.DataDir)
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return writeRawSyncStatus(out, report)
	} else if err != nil {
		return err
	}
	store, err := rawcheckpoint.OpenReadOnly(ctx, path)
	if err != nil {
		return err
	}
	defer store.Close()
	status, err := store.ClientStatus(ctx)
	if err != nil {
		return err
	}
	report.ClientStatus = status
	return writeRawSyncStatus(out, report)
}

func writeRawSyncStatus(out io.Writer, status any) error {
	payload, err := json.Marshal(status)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, string(payload))
	return err
}

func rawSyncCheckpointPath(dataDir string) string {
	return filepath.Join(dataDir, "raw-sync", "checkpoint.db")
}

func firstNonempty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}
