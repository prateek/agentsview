package main

import (
	"errors"

	"github.com/spf13/cobra"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/s3reader"
)

func newRawS3ReaderCommand(status bool) *cobra.Command {
	cmd := &cobra.Command{Use: "s3-refresh", Short: "Index configured S3 archives once with the local daemon stopped", Args: cobra.NoArgs, SilenceUsage: true}
	if status {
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
		ctx := cmd.Context()
		if status {
			database, err := openReadOnlyDBAllowScoped(ctx, cfg)
			if err != nil {
				return err
			}
			defer database.Close()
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
		reports, err := s3reader.RefreshAll(ctx, cfg, database, nil, nil)
		return errors.Join(err, writeArchiveJSON(cmd.OutOrStdout(), reports))
	}
	return cmd
}
