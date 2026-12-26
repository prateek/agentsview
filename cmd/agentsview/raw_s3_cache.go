package main

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/spf13/cobra"
	"go.kenn.io/agentsview/internal/raws3"
)

func newRawS3Cache(evict bool) *cobra.Command {
	var bucket, manifest string
	var insecure bool
	var policy raws3.Retention
	cmd := &cobra.Command{
		Use:          "s3-cache DIR",
		Short:        "Keep independent read-only copies in a managed local directory",
		SilenceUsage: true,
		Args:         cobra.ExactArgs(1),
	}
	if evict {
		cmd.Use = "s3-evict DIR"
		cmd.Short = "Preview verified removal of managed local copies"
		cmd.Long = cmd.Short + ".\n\n" +
			"Checks an exact restore with separate read-only storage credentials. " +
			"Set AGENTSVIEW_S3_VERIFY_ACCESS_KEY_ID and AGENTSVIEW_S3_VERIFY_SECRET_ACCESS_KEY. " +
			"For encrypted archives set AGENTSVIEW_S3_KEY_FILE to a reader or recovery key. " +
			"Only directories created by s3-cache are eligible."
		cmd.Flags().DurationVar(&policy.OlderThan, "older-than", 30*24*time.Hour, "Minimum time since installation")
		cmd.Flags().StringArrayVar(&policy.Keep, "keep", nil, "Retain this cached manifest for the current run (repeatable)")
		cmd.Flags().BoolVar(&policy.Apply, "apply", false, "Remove verified local copies")
	}
	cmd.Flags().StringVar(&bucket, "s3-bucket", "", "Dedicated single-writer archive bucket")
	cmd.Flags().StringVar(&manifest, "manifest", "", "Operate on a single exact historical manifest")
	cmd.Flags().BoolVar(&insecure, "allow-insecure-http", false, "Allow HTTP on loopback for tests")
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		if cmd.Flags().Changed("manifest") && manifest == "" {
			return errors.New("--manifest cannot be empty")
		}
		ctx := cmd.Context()
		open := openRawS3
		if evict {
			open = openRawS3Verifier
		}
		store, dest, err := open(ctx, bucket, insecure)
		if err != nil {
			return err
		}
		cache := raws3.LocalCache{Directory: args[0], Reader: store, Destination: dest}
		var results []raws3.CacheResult
		if evict {
			results, err = cache.Evict(ctx, manifest, policy)
		} else {
			results, err = cache.Populate(ctx, manifest)
		}
		return printCacheResults(cmd, results, err)
	}
	return cmd
}

func printCacheResults(cmd *cobra.Command, results []raws3.CacheResult, runErr error) error {
	if len(results) == 0 && runErr != nil {
		return runErr
	}
	data, err := json.Marshal(results)
	if err != nil {
		return errors.Join(runErr, err)
	}
	_, err = fmt.Fprintln(cmd.OutOrStdout(), string(data))
	return errors.Join(runErr, err)
}

func openRawS3Verifier(ctx context.Context, bucket string, insecure bool) (*raws3.Store, string, error) {
	id := os.Getenv("AGENTSVIEW_S3_VERIFY_ACCESS_KEY_ID")
	secret := os.Getenv("AGENTSVIEW_S3_VERIFY_SECRET_ACCESS_KEY")
	token := os.Getenv("AGENTSVIEW_S3_VERIFY_SESSION_TOKEN")
	if id == "" || secret == "" || id == os.Getenv("AWS_ACCESS_KEY_ID") {
		return nil, "", errors.New("set distinct AGENTSVIEW_S3_VERIFY_ACCESS_KEY_ID and AGENTSVIEW_S3_VERIFY_SECRET_ACCESS_KEY for a read-only verifier")
	}
	store, dest, err := openRawS3WithAccess(ctx, bucket, insecure, id, secret, token)
	if err != nil {
		return nil, "", err
	}
	if rawS3EncryptionRequested() && !store.ReadOnly() {
		return nil, "", errors.New("encrypted eviction requires a reader or recovery key")
	}
	return store, dest, nil
}
