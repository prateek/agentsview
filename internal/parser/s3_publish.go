package parser

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// S3Publication names the exact object accessible to a normal S3 reader.
type S3Publication struct {
	SHA256 string `json:"sha256"`
	URI    string `json:"uri"`
	Status string `json:"status"`
}

var publishBucket = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$`)
var publishSegment = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

// PublishS3Transcript creates one native object or conditionally extends a
// verified prefix. Configured ingestion roots never authorize a write.
func PublishS3Transcript(ctx context.Context, destination string, agent AgentType, rel string, data []byte, allowAppend bool) (S3Publication, error) {
	var result S3Publication
	bucket, prefix := parseS3URI(destination)
	if !strings.HasPrefix(destination, "s3://") || !publishBucket.MatchString(bucket) || !strings.HasSuffix(prefix, "/raw/"+string(agent)) || S3MachineFromRoot(destination, agent) == "" {
		return result, errors.New("expected s3://bucket/<machine>/raw/" + string(agent))
	}
	key := prefix + "/" + rel
	for _, segment := range strings.Split(key, "/") {
		if segment == "." || segment == ".." || !publishSegment.MatchString(segment) {
			return result, errors.New("unsupported S3 key component")
		}
	}
	if len(key) > 1024 {
		return result, errors.New("S3 key exceeds 1024 bytes")
	}
	if os.Getenv("AWS_ACCESS_KEY_ID") == "" || os.Getenv("AWS_SECRET_ACCESS_KEY") == "" {
		return result, errors.New("publication requires explicit AWS credentials")
	}
	endpoint, secure, err := s3EndpointConfig(os.Getenv("AWS_S3_ENDPOINT"))
	if err != nil || !secure && !isLoopbackS3Endpoint(endpoint) {
		return result, errors.New("publication requires HTTPS except for loopback endpoints")
	}
	client, err := s3Client(ctx, bucket)
	if err != nil {
		return result, err
	}

	digest := sha256.Sum256(data)
	input := &s3.PutObjectInput{
		Bucket: &bucket, Key: &key, Body: bytes.NewReader(data), IfNoneMatch: new("*"),
	}
	status := "created"
	if allowAppend {
		stored, err := readPublication(ctx, client, bucket, key, len(data))
		if err != nil {
			return result, err
		}
		if stored.matches(int64(len(data)), digest) {
			return publication(destination+"/"+rel, "unchanged", digest), nil
		}
		if stored.size <= 0 || stored.size >= int64(len(data)) || data[stored.size-1] != '\n' || !stored.matches(stored.size, sha256.Sum256(data[:stored.size])) {
			return result, errors.New("local transcript must extend the complete stored bytes")
		}
		if !strongObjectTag.MatchString(stored.etag) {
			return result, errors.New("S3 append requires an object ETag")
		}
		input.IfNoneMatch = nil
		input.IfMatch = &stored.etag
		status = "updated"
	}
	_, err = client.PutObject(ctx, input, func(o *s3.Options) {
		// Use the same readback proof on endpoints with different checksum support.
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
	})
	if err != nil {
		response, ok := errors.AsType[*awshttp.ResponseError](err)
		if !ok || response.HTTPStatusCode() != http.StatusPreconditionFailed && response.HTTPStatusCode() != http.StatusConflict {
			return result, fmt.Errorf("publish S3 transcript: %w", err)
		}
		status = "unchanged"
	}
	stored, err := readPublication(ctx, client, bucket, key, len(data))
	if err != nil {
		return result, err
	}
	if !stored.matches(int64(len(data)), digest) {
		return result, errors.New("different transcript at this key, publication unverified")
	}
	return publication(destination+"/"+rel, status, digest), nil
}

func publication(uri, status string, digest [32]byte) S3Publication {
	return S3Publication{URI: uri, Status: status, SHA256: hex.EncodeToString(digest[:])}
}

var strongObjectTag = regexp.MustCompile(`^"[^"]+"$`)

// The ETag is the write precondition. Verify bytes independently because
// providers need not derive ETags from the content digest.
type storedPublication struct {
	etag   string
	size   int64
	sha256 []byte
}

func (s storedPublication) matches(size int64, digest [32]byte) bool {
	return s.size == size && bytes.Equal(s.sha256, digest[:])
}

func readPublication(ctx context.Context, client *s3.Client, bucket, key string, limit int) (storedPublication, error) {
	var result storedPublication
	stored, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: &bucket, Key: &key})
	if err != nil {
		return result, fmt.Errorf("read S3 transcript: %w", err)
	}
	defer stored.Body.Close()
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(stored.Body, int64(limit)+1))
	if err != nil {
		return result, err
	}
	return storedPublication{etag: aws.ToString(stored.ETag), size: n, sha256: h.Sum(nil)}, nil
}
