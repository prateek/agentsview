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

func openRawS3(ctx context.Context, bucket string, insecure bool) (*raws3.Store, string, error) {
	endpoint := strings.TrimRight(os.Getenv("AWS_S3_ENDPOINT"), "/")
	id, secret := os.Getenv("AWS_ACCESS_KEY_ID"), os.Getenv("AWS_SECRET_ACCESS_KEY")
	if id == "" || secret == "" || endpoint == "" {
		return nil, "", errors.New("set AWS_S3_ENDPOINT, AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY")
	}
	store, err := raws3.Open(ctx, s3.Config{
		Bucket: bucket, Endpoint: endpoint, Region: os.Getenv("AWS_REGION"),
		Credentials:            credentials.NewStaticCredentialsProvider(id, secret, os.Getenv("AWS_SESSION_TOKEN")),
		AllowInsecureTransport: insecure,
	})
	return store, endpoint + "/" + bucket + "/" + raws3.Prefix, err
}

func newRawS3Read(restore bool) *cobra.Command {
	var bucket, manifest string
	var insecure bool
	cmd := &cobra.Command{Use: "s3-list", Short: "List all committed raw S3 revisions, marking the latest per source (experimental)", Args: cobra.NoArgs, SilenceUsage: true}
	if restore {
		cmd.Use = "s3-restore DEST"
		cmd.Short = "Recover verified current sources to a new directory (experimental)"
		cmd.Args = cobra.ExactArgs(1)
		cmd.Flags().StringVar(&manifest, "manifest", "", "Restore only this exact historical manifest")
	}
	cmd.Flags().StringVar(&bucket, "s3-bucket", "", "Dedicated single-writer archive bucket")
	cmd.Flags().BoolVar(&insecure, "allow-insecure-http", false, "Allow HTTP on loopback for tests")
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		store, _, err := openRawS3(cmd.Context(), bucket, insecure)
		if err != nil {
			return err
		}
		var result any
		if restore {
			result, err = store.Restore(cmd.Context(), args[0], manifest)
		} else {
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
