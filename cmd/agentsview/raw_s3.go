package main

import (
	"context"
	"errors"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"

	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/spf13/cobra"
	"go.kenn.io/agentsview/internal/raws3"
	"go.kenn.io/agentsview/internal/rawsync"
	"go.kenn.io/agentsview/internal/rawupload"
	"go.kenn.io/kit/objectstore/s3"
)

const (
	rawS3KeyFile    = "AGENTSVIEW_S3_KEY_FILE"
	rawS3Checkpoint = "AGENTSVIEW_S3_CHECKPOINT"
)

func rawS3EncryptionRequested() bool {
	_, key := os.LookupEnv(rawS3KeyFile)
	_, checkpoint := os.LookupEnv(rawS3Checkpoint)
	return key || checkpoint
}

func rawS3Context(parent context.Context) (context.Context, context.CancelFunc) {
	return signal.NotifyContext(parent, os.Interrupt, syscall.SIGTERM)
}

func newRawS3Keygen() *cobra.Command {
	return &cobra.Command{
		Use:   "s3-keygen DIR",
		Short: "Create private writer, reader and offline recovery key files for one new S3 archive",
		Long: "Create writer.json, reader.json and recovery.json in a new private directory. " +
			"Secure the recovery copy offline. Set AGENTSVIEW_S3_KEY_FILE to the key file for this machine. " +
			"Set AGENTSVIEW_S3_CHECKPOINT before first upload to pin signed history outside the bucket.",
		Args: cobra.ExactArgs(1), SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx, stop := rawS3Context(cmd.Context())
			defer stop()
			return raws3.GenerateKeys(ctx, args[0])
		},
	}
}

func openRawS3(ctx context.Context, bucket string, insecure bool) (*raws3.Store, string, error) {
	return openRawS3Using(ctx, bucket, insecure, raws3.OpenWithKey)
}

type rawS3Opener func(context.Context, s3.Config, string, string) (*raws3.Store, error)

func openRawS3Using(ctx context.Context, bucket string, insecure bool, open rawS3Opener) (*raws3.Store, string, error) {
	return rawS3AccessFromEnv("AWS_").connect(ctx, bucket, insecure, open)
}

type rawS3Access struct {
	endpoint, region  string
	id, secret, token string
}

func rawS3AccessFromEnv(prefix string) rawS3Access {
	return rawS3Access{
		endpoint: strings.TrimRight(os.Getenv("AWS_S3_ENDPOINT"), "/"),
		region:   os.Getenv("AWS_REGION"),
		id:       os.Getenv(prefix + "ACCESS_KEY_ID"),
		secret:   os.Getenv(prefix + "SECRET_ACCESS_KEY"),
		token:    os.Getenv(prefix + "SESSION_TOKEN"),
	}
}

func (a rawS3Access) connect(ctx context.Context, bucket string, insecure bool, open rawS3Opener) (*raws3.Store, string, error) {
	keyPath := os.Getenv(rawS3KeyFile)
	if rawS3EncryptionRequested() && keyPath == "" {
		return nil, "", errors.New("set AGENTSVIEW_S3_KEY_FILE to a private S3 archive key file")
	}
	checkpoint, hasCheckpoint := os.LookupEnv(rawS3Checkpoint)
	if hasCheckpoint && checkpoint == "" {
		return nil, "", errors.New("AGENTSVIEW_S3_CHECKPOINT must name a local file")
	}
	if a.id == "" || a.secret == "" || a.endpoint == "" {
		return nil, "", errors.New("set AWS_S3_ENDPOINT, AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY")
	}
	store, err := open(ctx, s3.Config{
		Bucket: bucket, Endpoint: a.endpoint, Region: a.region,
		Credentials:            credentials.NewStaticCredentialsProvider(a.id, a.secret, a.token),
		AllowInsecureTransport: insecure,
	}, keyPath, checkpoint)
	if err != nil {
		return nil, "", err
	}
	return store, a.endpoint + "/" + bucket + "/" + store.Identity().TenantID, nil
}

func newRawS3Read(restore bool) *cobra.Command {
	var bucket, manifest, snapshot string
	var insecure, snapshots bool
	cmd := &cobra.Command{Use: "s3-list", Short: "List all committed raw S3 revisions, marking the latest per source (experimental)", Args: cobra.NoArgs, SilenceUsage: true}
	if restore {
		cmd.Use = "s3-restore DEST"
		cmd.Short = "Recover verified current sources to a new directory (experimental)"
		cmd.Args = cobra.ExactArgs(1)
		cmd.Flags().StringVar(&manifest, "manifest", "", "Restore only this exact historical manifest")
		cmd.Flags().StringVar(&snapshot, "snapshot", "", "Restore the exact members of one complete snapshot")
		cmd.MarkFlagsMutuallyExclusive("manifest", "snapshot")
	} else {
		cmd.Flags().BoolVar(&snapshots, "snapshots", false, "List complete snapshots instead of individual revisions")
	}
	cmd.Flags().StringVar(&bucket, "s3-bucket", "", "Dedicated single-writer archive bucket")
	cmd.Flags().BoolVar(&insecure, "allow-insecure-http", false, "Allow HTTP on loopback for tests")
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		if restore && ((cmd.Flags().Changed("manifest") && manifest == "") || (cmd.Flags().Changed("snapshot") && snapshot == "")) {
			return errors.New("an explicit restore selection cannot be empty")
		}
		ctx, stop := rawS3Context(cmd.Context())
		defer stop()
		store, _, err := openRawS3(ctx, bucket, insecure)
		if err != nil {
			return err
		}
		var result any
		switch {
		case restore && cmd.Flags().Changed("snapshot"):
			result, err = store.RestoreSnapshot(ctx, args[0], snapshot)
		case restore:
			result, err = store.Restore(ctx, args[0], manifest)
		case snapshots:
			result, err = store.Snapshots(ctx)
		default:
			result, err = store.Catalog(ctx)
		}
		if err != nil {
			return err
		}
		return writeArchiveJSON(cmd.OutOrStdout(), result)
	}
	return cmd
}

// rawS3Push records successful remote acknowledgements for this invocation.
// A backfill may also reuse an earlier local proof without uploading anything.
// Report those separately from this invocation’s confirmations.
type rawS3Push struct {
	rawupload.Transport
	mu        sync.Mutex
	committed []rawS3Commit
}

type rawS3Commit struct {
	ManifestID string               `json:"manifest_id"`
	Generation int64                `json:"generation"`
	Kind       rawsync.ManifestKind `json:"kind"`
}

func (p *rawS3Push) CommitManifest(ctx context.Context, m rawsync.Manifest) (rawsync.CommitResult, error) {
	result, err := p.Transport.CommitManifest(ctx, m)
	if err == nil {
		p.mu.Lock()
		p.committed = append(p.committed, rawS3Commit{
			ManifestID: result.ManifestID, Generation: result.Generation, Kind: m.Kind,
		})
		p.mu.Unlock()
	}
	return result, err
}
