package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"go.kenn.io/agentsview/internal/s3protect"

	"go.kenn.io/agentsview/internal/raws3"
)

func openNativeReplica(ctx context.Context, bucket string, insecure, apply bool) (*raws3.Store, error) {
	access := rawS3AccessFromEnv("AGENTSVIEW_S3_REPLICA_")
	endpoint := strings.TrimRight(os.Getenv("AGENTSVIEW_S3_REPLICA_ENDPOINT"), "/")
	region := os.Getenv("AGENTSVIEW_S3_REPLICA_REGION")
	if !apply && endpoint == "" && access.id == "" && access.secret == "" && access.token == "" && region == "" {
		return nil, nil
	}
	if endpoint == "" || access.id == "" || access.secret == "" {
		return nil, errors.New("set AGENTSVIEW_S3_REPLICA_ENDPOINT, AGENTSVIEW_S3_REPLICA_ACCESS_KEY_ID and AGENTSVIEW_S3_REPLICA_SECRET_ACCESS_KEY for an independent read-only replica")
	}
	if access.id == os.Getenv("AWS_ACCESS_KEY_ID") || access.id == os.Getenv("AGENTSVIEW_S3_VERIFY_ACCESS_KEY_ID") {
		return nil, errors.New("the replica requires an access key ID distinct from both the writer and primary verifier")
	}
	primary, err := s3protect.EndpointIdentity(access.endpoint)
	if err != nil {
		return nil, errors.New("invalid AWS_S3_ENDPOINT")
	}
	replica, err := s3protect.EndpointIdentity(endpoint)
	if err != nil {
		return nil, errors.New("invalid AGENTSVIEW_S3_REPLICA_ENDPOINT")
	}
	if primary == replica {
		return nil, errors.New("AGENTSVIEW_S3_REPLICA_ENDPOINT must differ from the primary endpoint")
	}

	access.endpoint = endpoint
	if region != "" {
		access.region = region
	}
	store, _, err := access.connect(ctx, bucket, insecure, rawS3ReadOnly)
	if err != nil {
		return nil, fmt.Errorf("open independent S3 replica: %w", err)
	}
	return store, nil
}
