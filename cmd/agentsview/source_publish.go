package main

import (
	"errors"
	"fmt"

	"github.com/spf13/cobra"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/sessionmaterialize"
)

func newSourcePublishCommand() *cobra.Command {
	var destination string
	var allowAppend bool
	cmd := &cobra.Command{
		Use: "publish <id>", Short: "Publish a finished local Claude or Codex transcript to an S3 session source",
		Long: "Upload one indexed, self-contained local Claude or Codex transcript. End the session and sync it first. " +
			"The private bucket and its readers receive the full plaintext original. " +
			"Use a separate bucket from raw archives. First use reserves a marker at the bucket root. " +
			"An existing object must be byte-identical unless --append verifies a strict extension.",
		Example: "  agentsview source publish <id> --to s3://example-history/laptop/raw/claude",
		Args:    cobra.ExactArgs(1), SilenceUsage: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			if destination == "" {
				return errors.New("--to is required")
			}
			if rawS3EncryptionRequested() {
				return errors.New("source publish uploads plaintext, use source raw backfill --s3-bucket for encrypted archives")
			}
			if cmd.Flags().Changed("server") || cmd.Flags().Changed("server-token-file") || cmd.Flags().Changed("pg") {
				return errors.New("source publish requires the local archive")
			}
			cfg, err := config.LoadReadOnlyFor(config.ScopeLocal)
			if err != nil {
				return err
			}
			if cfg.ArchiveContent.UsageOnly() {
				return errors.New("source publish is unavailable with archive_content=usage")
			}
			ctx := cmd.Context()
			database, err := openReadOnlyDB(ctx, cfg)
			if err != nil {
				return err
			}
			defer database.Close()
			session, err := database.GetSessionFull(ctx, args[0])
			if err != nil {
				return err
			}
			if session == nil {
				return errors.New("local session not found, supply its full indexed ID")
			}
			if session.FilePath == nil {
				return errors.New("missing indexed file path")
			}
			ids, err := database.ListSessionIDsByFilePath(ctx, *session.FilePath, session.Agent)
			if err != nil {
				return err
			}
			if len(ids) != 1 || ids[0] != session.ID {
				return errors.New("expected one indexed conversation in the original file")
			}
			hash, ok := database.GetSessionFileHash(ctx, session.ID)
			if !ok || hash == "" {
				return errors.New("missing indexed source hash, run source sync --rescan first")
			}
			rel, data, err := sessionmaterialize.LocalTranscript(ctx, cfg, session, hash)
			if err != nil {
				return err
			}
			result, err := parser.PublishS3Transcript(ctx, destination, parser.AgentType(session.Agent), rel, data, allowAppend)
			if err != nil {
				return err
			}
			if outputFormat(cmd) == "json" {
				return writeArchiveJSON(cmd.OutOrStdout(), result)
			}
			_, err = fmt.Fprintln(cmd.OutOrStdout(), result.Status, result.URI)
			return err
		},
	}
	registerFormatFlags(cmd.Flags())
	cmd.Flags().BoolVar(&allowAppend, "append", false, "Replace an existing object only with a verified extension (latest bytes only)")
	cmd.Flags().StringVar(&destination, "to", "", "Explicit private S3 root ending in <machine>/raw/<agent> (plaintext)")
	return cmd
}
