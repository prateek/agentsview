package s3protect

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go/logging"
	"go.kenn.io/agentsview/internal/raws3"
	"go.kenn.io/agentsview/internal/s3layout"
	"go.kenn.io/kit/safefileio"
)

const (
	maxKeys        = 500_000
	maxWireBytes   = raws3.MaxWireBytes
	pageSize       = 1_000
	maxCursorBytes = 8192
)

func validKey(key string) bool { return raws3.ValidProtectedKey(key) }

type slot struct {
	Size    int64
	ETag    string
	Version string
}

type remote struct {
	bucket string
	client *s3.Client
}

// The caller validates the bare endpoint, including explicit loopback opt-in.
// Keep the two accounts isolated from ambient AWS credentials and proxies.
func newRemote(endpoint, region, bucket, id, secret, token string) *remote {
	client := &http.Client{
		Transport: &http.Transport{
			DialContext:            (&net.Dialer{Timeout: 10 * time.Second}).DialContext,
			ForceAttemptHTTP2:      true,
			DisableCompression:     true,
			IdleConnTimeout:        30 * time.Second,
			ResponseHeaderTimeout:  60 * time.Second,
			TLSHandshakeTimeout:    10 * time.Second,
			MaxResponseHeaderBytes: 1 << 20,
		},
		Timeout:       10 * time.Minute,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return &remote{bucket, s3.New(s3.Options{
		BaseEndpoint: aws.String(endpoint), UsePathStyle: true, Region: region,
		HTTPClient:                 archiveClient{client, strings.TrimSuffix(endpoint, "/")},
		Credentials:                credentials.NewStaticCredentialsProvider(id, secret, token),
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenRequired,
		ResponseChecksumValidation: aws.ResponseChecksumValidationWhenRequired,
		Logger:                     logging.Nop{},
	})}
}

type archiveClient struct {
	client   *http.Client
	endpoint string
}

func (c archiveClient) Do(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme+"://"+req.URL.Host != c.endpoint {
		return nil, errors.New("archive request left the configured endpoint")
	}
	res, err := c.client.Do(req)
	if err != nil {
		return nil, err
	}
	// Object reads are streamed to disk. Bound the XML the SDK decodes in
	// memory, including successful list responses and unexpected errors.
	q := req.URL.Query()
	if req.Method != http.MethodGet || q.Has("versions") || q.Has("list-type") || res.StatusCode != http.StatusOK {
		res.Body = struct {
			io.Reader
			io.Closer
		}{io.LimitReader(res.Body, 8<<20), res.Body}
	}
	return res, nil
}

// Raw SDK errors can include signed URLs, credentials or remote response text.
func requestError(op string, err error) error {
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded} {
		if errors.Is(err, cause) {
			return fmt.Errorf("S3 %s: %w", op, cause)
		}
	}
	if response, ok := errors.AsType[interface {
		error
		HTTPStatusCode() int
	}](err); ok && response.HTTPStatusCode() > 0 {
		return fmt.Errorf("S3 %s failed (HTTP %d)", op, response.HTTPStatusCode())
	}
	return fmt.Errorf("S3 %s failed, check endpoint, connectivity and credentials", op)
}

func (r *remote) list(ctx context.Context, versions bool) (map[string]slot, error) {
	inv := make(map[string]slot)
	add := func(key string, item slot) error {
		if len(inv) >= maxKeys {
			return errors.New("archive exceeds object limit")
		}
		if !validKey(key) || item.Size < 1 || item.Size > maxWireBytes ||
			len(item.ETag) < 3 || len(item.ETag) > 256 || item.ETag[0] != '"' || item.ETag[len(item.ETag)-1] != '"' {
			return errors.New("invalid encrypted archive listing entry")
		}
		if _, ok := inv[key]; ok {
			return errors.New("duplicate object or hidden replica version")
		}
		inv[key] = item
		return nil
	}
	var err error
	if versions {
		err = r.listVersions(ctx, add)
	} else {
		err = r.listPrimary(ctx, add)
	}
	if err != nil {
		return nil, err
	}
	return inv, nil
}

func (r *remote) listPrimary(ctx context.Context, add func(string, slot) error) error {
	in := &s3.ListObjectsV2Input{Bucket: &r.bucket, Prefix: aws.String(s3layout.ReservedPrefix), MaxKeys: aws.Int32(pageSize)}
	for {
		page, err := r.client.ListObjectsV2(ctx, in)
		if err != nil {
			return requestError("ListObjectsV2", err)
		}
		n := len(page.Contents)
		if aws.ToString(page.Name) != r.bucket || page.IsTruncated == nil || n > pageSize ||
			page.KeyCount == nil || *page.KeyCount != int32(n) || len(page.CommonPrefixes) != 0 {
			return errors.New("incomplete primary archive listing")
		}
		for _, row := range page.Contents {
			if err := add(aws.ToString(row.Key), slot{Size: aws.ToInt64(row.Size), ETag: aws.ToString(row.ETag)}); err != nil {
				return err
			}
		}
		next := aws.ToString(page.NextContinuationToken)
		if !*page.IsTruncated && next == "" {
			return nil
		}
		if !*page.IsTruncated || n == 0 || len(next) > maxCursorBytes || next == "" || next == aws.ToString(in.ContinuationToken) {
			return errors.New("invalid primary archive continuation")
		}
		in.ContinuationToken = page.NextContinuationToken
	}
}

// The replica must have exactly one version per key. A successful GET of
// the current object alone cannot establish that old versions remain visible.
func (r *remote) listVersions(ctx context.Context, add func(string, slot) error) error {
	in := &s3.ListObjectVersionsInput{Bucket: &r.bucket, Prefix: aws.String(s3layout.ReservedPrefix), MaxKeys: aws.Int32(pageSize)}
	for {
		page, err := r.client.ListObjectVersions(ctx, in)
		if err != nil {
			return requestError("ListObjectVersions", err)
		}
		if aws.ToString(page.Name) != r.bucket || page.IsTruncated == nil || len(page.Versions) > pageSize ||
			len(page.CommonPrefixes) != 0 || len(page.DeleteMarkers) != 0 {
			return errors.New("replica version listing incomplete or contains delete markers")
		}
		for _, row := range page.Versions {
			id := aws.ToString(row.VersionId)
			if !aws.ToBool(row.IsLatest) || id == "" || id == "null" || len(id) > 1024 {
				return errors.New("replica contains hidden or unversioned objects")
			}
			if err := add(aws.ToString(row.Key), slot{aws.ToInt64(row.Size), aws.ToString(row.ETag), id}); err != nil {
				return err
			}
		}
		key := aws.ToString(page.NextKeyMarker)
		id := aws.ToString(page.NextVersionIdMarker)
		if !*page.IsTruncated && key == "" && id == "" {
			return nil
		}
		// MinIO can append cache metadata to NextKeyMarker. Pass the bounded
		// cursor back verbatim. Only the rows delivered to add are object keys.
		if !*page.IsTruncated || len(page.Versions) == 0 || key == "" || len(key) > maxCursorBytes ||
			len(id) > 1024 || key == aws.ToString(in.KeyMarker) {
			return errors.New("invalid replica version continuation")
		}
		in.KeyMarker, in.VersionIdMarker = page.NextKeyMarker, page.NextVersionIdMarker
	}
}

func (r *remote) fetch(ctx context.Context, key string, item slot, path string) (time.Time, error) {
	return r.download(ctx, key, item, path, item.Version != "")
}

// Recovery needs the exact version in a signed inventory. A reader need
// not have permission to inspect its present retention policy.
func (r *remote) fetchRecovery(ctx context.Context, key string, item slot, path string) error {
	if item.Version == "" {
		return errors.New("recovery requires a pinned version")
	}
	_, err := r.download(ctx, key, item, path, false)
	return err
}

func (r *remote) download(ctx context.Context, key string, item slot, path string, requireRetention bool) (until time.Time, resultErr error) {
	if !validKey(key) || item.Size < 1 || item.Size > maxWireBytes || item.Version == "null" ||
		len(item.Version) > 1024 || item.Version == "" && item.ETag == "" {
		return until, errors.New("invalid archive read selection")
	}
	in := &s3.GetObjectInput{Bucket: &r.bucket, Key: &key}
	if item.ETag != "" {
		in.IfMatch = &item.ETag
	}
	if item.Version != "" {
		in.VersionId = &item.Version
	}
	obj, err := r.client.GetObject(ctx, in)
	if err != nil {
		return until, requestError("GetObject", err)
	}
	defer func() {
		if err := obj.Body.Close(); err != nil {
			resultErr = errors.Join(resultErr, errors.New("S3 GetObject failed to close response"))
		}
	}()
	if aws.ToInt64(obj.ContentLength) != item.Size || obj.ContentRange != nil ||
		item.ETag != "" && aws.ToString(obj.ETag) != item.ETag ||
		item.Version != "" && aws.ToString(obj.VersionId) != item.Version {
		return until, errors.New("S3 returned a different object revision")
	}
	if requireRetention {
		if obj.ObjectLockMode != types.ObjectLockModeCompliance || obj.ObjectLockRetainUntilDate == nil {
			return until, errors.New("replica COMPLIANCE retention missing")
		}
		until = obj.ObjectLockRetainUntilDate.UTC()
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return until, errors.New("cannot create private archive staging directory")
	}
	f, err := safefileio.CreatePrivateFile(path)
	if err != nil {
		return until, errors.New("cannot create new archive staging file")
	}
	n, err := io.Copy(f, io.LimitReader(obj.Body, item.Size+1))
	if closeErr := f.Close(); err != nil || closeErr != nil || n != item.Size {
		_ = os.Remove(path)
		return until, errors.Join(ctx.Err(), errors.New("incomplete archive read or staging write"))
	}
	return until, nil
}

func (r *remote) create(ctx context.Context, key, path string, size int64) error {
	if !validKey(key) || size < 1 || size > maxWireBytes {
		return errors.New("invalid archive write selection")
	}
	f, err := safefileio.OpenCurrentUserFile(path)
	if err != nil {
		return errors.New("cannot open staged archive object")
	}
	defer f.Close()
	if err := safefileio.ValidatePrivateCurrentUserFile(f); err != nil {
		return errors.New("staged archive object is not private")
	}
	if info, err := f.Stat(); err != nil || info.Size() != size {
		return errors.New("staged archive object size changed")
	}
	_, err = r.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: &r.bucket, Key: &key, Body: f, ContentLength: &size, IfNoneMatch: aws.String("*"),
	})
	if err != nil {
		return requestError("create-only PutObject", err)
	}
	return nil
}
