package main

import (
	"errors"
	"fmt"

	"github.com/spf13/cobra"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/s3reader"
)

func newRawS3ReaderCommand(status bool) *cobra.Command {
	cmd := &cobra.Command{Use: "s3-refresh", Short: "Index configured S3 archives once with the local daemon stopped", Args: cobra.NoArgs, SilenceUsage: true}
	var health bool
	if status {
		cmd.Flags().BoolVar(&health, "health", false, "Show the last refresh outcome and catalog verification time per reader")
		cmd.Use = "s3-status"
		cmd.Short = "Show last observed and indexed S3 revisions without contacting storage"
	}
	cmd.RunE = func(cmd *cobra.Command, _ []string) error {
		cfg, err := config.LoadPFlags(cmd.Flags())
		if err != nil {
			return err
		}
		if len(cfg.S3Readers) == 0 {
			return errors.New("configure at least one [[s3_readers]] entry")
		}
		ctx, stop := rawS3Context(cmd.Context())
		defer stop()
		if status {
			database, err := openReadOnlyDBAllowScoped(ctx, cfg)
			if err != nil {
				return err
			}
			defer database.Close()
			reports, err := s3reader.Health(ctx, cfg, database)
			if err != nil {
				return err
			}
			if health {
				return writeArchiveJSON(cmd.OutOrStdout(), reports)
			}
			for _, report := range reports {
				if warning := report.Warning(); warning != "" {
					fmt.Fprintln(cmd.ErrOrStderr(), warning+", run agentsview source raw s3-status --health")
				}
			}
			progress, err := s3reader.Progress(ctx, cfg, database)
			if err != nil {
				return err
			}
			return writeArchiveJSON(cmd.OutOrStdout(), progress)
		}
		database, lock, err := openWriteDB(ctx, cfg)
		if err != nil {
			return err
		}
		defer func() { _ = lock.Close() }()
		defer database.Close()
		reports, err := s3reader.RefreshAll(ctx, cfg, database)
		return errors.Join(err, writeArchiveJSON(cmd.OutOrStdout(), reports))
	}
	return cmd
}
