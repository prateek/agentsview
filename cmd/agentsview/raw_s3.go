package main

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"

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

func newRawS3Keygen() *cobra.Command {
	return &cobra.Command{
		Use:   "s3-keygen DIR",
		Short: "Create private writer, reader and offline recovery key files for one new S3 archive",
		Long: "Create writer.json, reader.json and recovery.json in a new private directory. " +
			"Secure the recovery copy offline. Set AGENTSVIEW_S3_KEY_FILE to the key file for this machine. " +
			"Set AGENTSVIEW_S3_CHECKPOINT before first upload to pin signed history outside the bucket.",
		Args: cobra.ExactArgs(1), SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			return raws3.GenerateKeys(cmd.Context(), args[0])
		},
	}
}

func openRawS3(ctx context.Context, bucket string, insecure bool) (*raws3.Store, string, error) {
	return openRawS3WithAccess(ctx, bucket, insecure, os.Getenv("AWS_ACCESS_KEY_ID"), os.Getenv("AWS_SECRET_ACCESS_KEY"), os.Getenv("AWS_SESSION_TOKEN"))
}

func openRawS3WithAccess(ctx context.Context, bucket string, insecure bool, id, secret, token string) (*raws3.Store, string, error) {
	keyPath := os.Getenv(rawS3KeyFile)
	if rawS3EncryptionRequested() && keyPath == "" {
		return nil, "", errors.New("set AGENTSVIEW_S3_KEY_FILE to a private S3 archive key file")
	}
	checkpoint, hasCheckpoint := os.LookupEnv(rawS3Checkpoint)
	if hasCheckpoint && checkpoint == "" {
		return nil, "", errors.New("AGENTSVIEW_S3_CHECKPOINT must name a local file")
	}
	endpoint := strings.TrimRight(os.Getenv("AWS_S3_ENDPOINT"), "/")
	if id == "" || secret == "" || endpoint == "" {
		return nil, "", errors.New("set AWS_S3_ENDPOINT, AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY")
	}
	store, err := raws3.OpenWithKey(ctx, s3.Config{
		Bucket: bucket, Endpoint: endpoint, Region: os.Getenv("AWS_REGION"),
		Credentials:            credentials.NewStaticCredentialsProvider(id, secret, token),
		AllowInsecureTransport: insecure,
	}, keyPath, checkpoint)
	if err != nil {
		return nil, "", err
	}
	return store, endpoint + "/" + bucket + "/" + store.Identity().TenantID, nil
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
		store, _, err := openRawS3(cmd.Context(), bucket, insecure)
		if err != nil {
			return err
		}
		var result any
		switch {
		case restore && cmd.Flags().Changed("snapshot"):
			result, err = store.RestoreSnapshot(cmd.Context(), args[0], snapshot)
		case restore:
			result, err = store.Restore(cmd.Context(), args[0], manifest)
		case snapshots:
			result, err = store.Snapshots(cmd.Context())
		default:
			result, err = store.Catalog(cmd.Context())
		}
		if err != nil {
			return err
		}
		data, err := json.Marshal(result)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(cmd.OutOrStdout(), string(data))
		return err
	}
	return cmd
}

// rawS3Push records successful remote acknowledgements for this invocation.
// A backfill may also reuse an earlier local proof without uploading anything.
// Those are included in the existing aggregate counters only.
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
