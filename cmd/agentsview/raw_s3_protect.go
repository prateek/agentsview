package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/spf13/cobra"
	"go.kenn.io/agentsview/internal/s3protect"
)

func protectionAccount(prefix, endpoint, region string) s3protect.Access {
	a := rawS3AccessFromEnv(prefix)
	return s3protect.Access{Endpoint: endpoint, Region: region, ID: a.id, Secret: a.secret, Token: a.token}
}

func newRawS3Protect() *cobra.Command {
	cmd := &cobra.Command{
		Use: "s3-protect", Short: "Verify and recover an independent, retention-locked encrypted replica",
		Long: "Run on an independent host with a reader key and separate primary read, replica read and replica create credentials. Keep its signing seed and replica publisher off the sender.",
	}
	var dir string
	var insecure bool
	var timeout time.Duration
	var limit int64
	f := cmd.PersistentFlags()
	f.StringVar(&dir, "state-dir", "", "Private verifier state directory (init, run, status)")
	f.BoolVar(&insecure, "allow-insecure-http", false, "Allow HTTP only on loopback test endpoints")
	f.DurationVar(&timeout, "timeout", 30*time.Minute, "Time limit for this operation")
	f.Int64Var(&limit, "max-archive-bytes", 64<<30, "Maximum encrypted archive bytes per copy")
	var bucket, record, policy, manifest, snapshot string
	var minimum, warnBefore time.Duration
	initialize := &cobra.Command{Use: "init", Short: "Create a new issuer, trust policy and archive binding", Args: cobra.NoArgs}
	initialize.Flags().StringVar(&bucket, "s3-bucket", "", "Same archive bucket name at both stores")
	initialize.Flags().DurationVar(&minimum, "minimum-remaining", 0, "Required retention after removal, in whole seconds or longer (e.g. 720h)")
	run := &cobra.Command{Use: "run", Short: "Copy, restore and verify protected versions once and issue a fresh receipt", Args: cobra.NoArgs}
	status := &cobra.Command{Use: "status", Short: "Check local receipt health and optional current checkpoint without contacting storage", Args: cobra.NoArgs}
	status.Flags().DurationVar(&warnBefore, "warn-before", 0, "Report unhealthy this far before the remaining retention falls below policy")
	recoverCmd := &cobra.Command{Use: "recover DEST", Short: "Restore pinned replica versions to a new directory without the primary or issuer", Args: cobra.ExactArgs(1)}
	recoverCmd.Flags().StringVar(&record, "record-dir", "", "One saved signed recovery record directory")
	recoverCmd.Flags().StringVar(&policy, "policy", "", "Separately trusted policy file")
	recoverCmd.Flags().StringVar(&manifest, "manifest", "", "Restore a specific manifest in the protected archive")
	recoverCmd.Flags().StringVar(&snapshot, "snapshot", "", "Restore one complete snapshot")
	recoverCmd.MarkFlagsMutuallyExclusive("manifest", "snapshot")
	for _, child := range []*cobra.Command{initialize, run, status, recoverCmd} {
		child.SilenceUsage = true
		child.RunE = func(c *cobra.Command, args []string) error {
			if timeout <= 0 || limit <= 0 {
				return errors.New("positive timeout and archive size limit required")
			}
			parent, stop := rawS3Context(c.Context())
			defer stop()
			ctx, cancel := context.WithTimeout(parent, timeout)
			defer cancel()
			key := os.Getenv(rawS3KeyFile)
			src, dst := os.Getenv("AWS_S3_ENDPOINT"), os.Getenv("AGENTSVIEW_S3_REPLICA_ENDPOINT")
			region := os.Getenv("AGENTSVIEW_S3_REPLICA_REGION")
			if region == "" {
				region = os.Getenv("AWS_REGION")
			}
			reader := protectionAccount("AGENTSVIEW_S3_REPLICA_", dst, region)
			switch c {
			case initialize:
				return s3protect.Init(ctx, dir, bucket, src, dst, minimum, insecure)
			case recoverCmd:
				if c.Flags().Changed("manifest") && manifest == "" || c.Flags().Changed("snapshot") && snapshot == "" {
					return errors.New("explicit recovery selection must be nonempty")
				}
				report, err := s3protect.Recover(ctx, s3protect.Recovery{
					RecordDir: record, PolicyPath: policy, Key: key, Destination: args[0], Manifest: manifest, Snapshot: snapshot, Reader: reader, Insecure: insecure, MaxBytes: limit,
				})
				if err != nil {
					return err
				}
				return writeArchiveJSON(c.OutOrStdout(), report)
			}
			var result s3protect.Result
			var err error
			checkpoint, hasCheckpoint := os.LookupEnv(rawS3Checkpoint)
			switch {
			case c == status && hasCheckpoint && checkpoint == "":
				result.Stage = "configuration"
				err = errors.New("AGENTSVIEW_S3_CHECKPOINT must name a local file")
			case c == status:
				result, err = s3protect.Status(ctx, dir, checkpoint, warnBefore)
			default:
				result, err = s3protect.Run(ctx, s3protect.Options{
					Dir: dir, Checkpoint: checkpoint, Key: key, Insecure: insecure, MaxBytes: limit,
					Primary: protectionAccount("AGENTSVIEW_S3_VERIFY_", src, os.Getenv("AWS_REGION")),
					Reader:  reader, Writer: protectionAccount("AGENTSVIEW_S3_REPLICA_WRITE_", dst, region),
				})
			}
			if outErr := writeArchiveJSON(c.OutOrStdout(), result); outErr != nil {
				return errors.Join(err, outErr)
			}
			if err != nil {
				return fmt.Errorf("S3 protection unhealthy (%s): %w", result.Stage, err)
			}
			return nil
		}
		cmd.AddCommand(child)
	}
	return cmd
}
