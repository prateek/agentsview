package main

import (
	"context"
	"errors"
	"fmt"
	"regexp"

	"github.com/spf13/cobra"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/s3reader"
	"go.kenn.io/agentsview/internal/sessionmaterialize"
)

var materializeManifestID = regexp.MustCompile(`^[0-9a-f]{64}$`)

func newSessionMaterializeCommand() *cobra.Command {
	var cwd, expectedManifest string
	cmd := &cobra.Command{
		Use:   "materialize <id>",
		Short: "Install original session files for native resume",
		Long: "Install a Claude or Pi session and its companions, or a Codex thread and its history, from configured local, mirror, or S3 sources for a local checkout, then print a resume command. " +
			"Requires a local archive with conversation content; the original files must total at most 512 MiB. " +
			"End the running session and wait for any S3 uploader to finish before materializing. " +
			"Claude and Codex also support retained archives, configured snapshots, and configured directory attachments. " +
			"Before directory recovery, attach the archive directory or run its AgentsView instance once.",
		Example: "  agentsview session materialize <id> --cwd <path>",
		Args:    cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if cmd.Flags().Changed("server") || cmd.Flags().Changed("server-token-file") || cmd.Flags().Changed("pg") {
				return errors.New("session materialize requires the local archive; --server, --server-token-file and --pg are unsupported")
			}
			if cwd == "" {
				return errors.New("--cwd is required")
			}
			if cmd.Flags().Changed("expected-manifest") && !materializeManifestID.MatchString(expectedManifest) {
				return errors.New("--expected-manifest requires 64 lowercase hexadecimal characters")
			}
			cfg, err := config.LoadReadOnlyFor(config.ScopeLocal)
			if err != nil {
				return err
			}
			if cfg.ArchiveContent.UsageOnly() {
				return errors.New("session materialize is unavailable with archive_content=usage")
			}
			database, err := openReadOnlyDB(cmd.Context(), cfg)
			if err != nil {
				return err
			}
			defer database.Close()
			id, err := resolveSessionID(cmd.Context(), database, args[0])
			if err != nil {
				return err
			}
			if id == "" {
				return fmt.Errorf("session not in local archive: %s", args[0])
			}
			session, err := loadMaterializeSession(cmd.Context(), database, id, args[0])
			if err != nil {
				return err
			}
			if expectedManifest != "" {
				_, indexed, err := s3reader.RevisionRef(session)
				if err != nil {
					return errors.New("--expected-manifest requires a versioned S3 session")
				}
				if indexed != expectedManifest {
					return errors.New("indexed S3 revision changed since selection. Run agentsview source raw s3-status and select again")
				}
			}
			result, err := sessionmaterialize.MaterializeWithDB(cmd.Context(), cfg, database, session, cwd)
			if err != nil {
				return err
			}
			if outputFormat(cmd) == "json" {
				return writeArchiveJSON(cmd.OutOrStdout(), result)
			}
			_, err = fmt.Fprintln(cmd.OutOrStdout(), result.Command)
			return err
		},
	}
	cmd.Flags().StringVar(&cwd, "cwd", "", "Existing local checkout for the resumed session")
	cmd.Flags().StringVar(&expectedManifest, "expected-manifest", "", "Require this exact indexed S3 manifest ID from source raw s3-status")
	return cmd
}

func loadMaterializeSession(ctx context.Context, database *db.DB, id, requested string) (*db.Session, error) {
	session, err := database.GetSessionFull(ctx, id)
	if err == nil && session == nil {
		return nil, fmt.Errorf("session not in local archive: %s", requested)
	}
	return session, err
}
