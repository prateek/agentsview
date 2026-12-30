// Package s3reader follows versioned raw archives without upload authority.
package s3reader

import (
	"context"
	"crypto/sha256"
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
	store, binding, err := openReader(ctx, cfg, nil)
	return store.Store, binding, err
}

type readerStore struct {
	*raws3.Store
	memo        *raws3.PollMemo
	credentials [sha256.Size]byte
}

func (s readerStore) Catalog(ctx context.Context) ([]raws3.Revision, error) {
	return s.PollCatalog(ctx, s.memo, s.credentials)
}

func openReader(ctx context.Context, cfg config.S3Reader, memo *raws3.PollMemo) (readerStore, string, error) {
	r, err := cfg.Normalize()
	if err != nil {
		return readerStore{}, "", err
	}
	id, secret, token := r.Credentials()
	if id == "" || secret == "" {
		return readerStore{}, "", fmt.Errorf("%w: set %sAWS_ACCESS_KEY_ID and %sAWS_SECRET_ACCESS_KEY for S3 reader %q",
			errCredentials, r.CredentialsPrefix, r.CredentialsPrefix, r.Name)
	}
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	store, binding, err := raws3.OpenReader(ctx, s3.Config{
		Bucket: r.Bucket, Endpoint: r.Endpoint, Region: r.Region,
		Credentials:            credentials.NewStaticCredentialsProvider(id, secret, token),
		AllowInsecureTransport: r.AllowInsecureHTTP,
	}, r.KeyFile, r.Checkpoint)
	reader := readerStore{Store: store, memo: memo}
	if memo != nil {
		reader.credentials = sha256.Sum256([]byte(id + "\x00" + secret + "\x00" + token))
	}
	return reader, binding, err
}
