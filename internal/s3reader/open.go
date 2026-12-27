// Package s3reader follows versioned raw archives without upload authority.
package s3reader

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/credentials"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/raws3"
	"go.kenn.io/kit/objectstore/s3"
)

var errCredentials = errors.New("missing S3 credentials")

// Open returns a read-only store and a stable destination binding. Catalog
// checks the optional signed checkpoint against the complete remote history.
func Open(ctx context.Context, cfg config.S3Reader) (*raws3.Store, string, error) {
	r, err := cfg.Normalize()
	if err != nil {
		return nil, "", err
	}
	id, secret, token := r.Credentials()
	if id == "" || secret == "" {
		return nil, "", fmt.Errorf("%w: set %sAWS_ACCESS_KEY_ID and %sAWS_SECRET_ACCESS_KEY for S3 reader %q",
			errCredentials, r.CredentialsPrefix, r.CredentialsPrefix, r.Name)
	}
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	return raws3.OpenReader(ctx, s3.Config{
		Bucket: r.Bucket, Endpoint: r.Endpoint, Region: r.Region,
		Credentials:            credentials.NewStaticCredentialsProvider(id, secret, token),
		AllowInsecureTransport: r.AllowInsecureHTTP,
	}, r.KeyFile, r.Checkpoint)
}
