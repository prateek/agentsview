package s3reader

import (
	"context"
	"errors"
	"strings"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/ingest"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawderive"
	"go.kenn.io/agentsview/internal/rawsync"
	syncer "go.kenn.io/agentsview/internal/sync"
)

// prepareWrites stages every session from one immutable source. A partial parse
// must leave the last searchable revision and all of its branches intact.
func prepareWrites(
	ctx context.Context, cfg config.Config, machine, storedPath string,
	manifest rawsync.CanonicalManifest, mat *rawderive.Materialization,
) ([]db.SessionBatchWrite, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if storedPath == "" || strings.Contains(machine, "~") {
		return nil, errors.New("invalid archive source identity")
	}
	agent := manifest.Manifest.Provider
	if agent != parser.AgentClaude && agent != parser.AgentCodex {
		return nil, errors.New("archive reader supports Claude and Codex sources only")
	}
	dispatch, err := rawderive.NewProviderParser(parser.ProviderFactories(), machine)
	if err != nil {
		return nil, err
	}
	// The raw dispatcher validates provider-owned membership and disables
	// filesystem project discovery for paths recorded on the other machine.
	parsed, err := dispatch.Parse(ctx, manifest, mat)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		// A provider error can include original paths and transcript content.
		return nil, errors.New("cannot parse the archived provider source")
	}
	out := parsed.Outcome
	if parsed.Tombstone || !out.ResultSetComplete || len(out.SourceErrors) != 0 ||
		out.SkipReason != parser.SkipNone || len(out.Results) == 0 ||
		len(out.ExcludedSessionIDs) != 0 || len(out.EmptyPlaceholderSessionIDs) != 0 {
		return nil, errors.New("archive source did not produce a complete set of sessions")
	}

	options := ingest.ContentOptions{
		ArchiveContent:          cfg.ArchiveContent,
		ToolResultImages:        cfg.ToolResultImages,
		BlockedResultCategories: ingest.BlockedCategorySet(cfg.ResultContentBlockedCategories),
	}
	seen := make(map[string]bool, len(out.Results))
	writes := make([]db.SessionBatchWrite, 0, len(out.Results))
	for _, member := range out.Results {
		result := member.Result
		session := &result.Session
		if member.DataVersion != parser.DataVersionCurrent || member.RetryReason != "" ||
			session.IsTruncated || session.MalformedLines != 0 || len(result.Messages) == 0 {
			return nil, errors.New("incomplete archived session, awaiting a valid source revision")
		}
		if session.Agent != agent || session.Machine != machine || session.ID == "" ||
			strings.Contains(session.ID, "~") || seen[session.ID] {
			return nil, errors.New("ambiguous or invalid archived session identity")
		}
		seen[session.ID] = true
		session.File.Path = storedPath
		syncer.ApplyIDPrefixToParsedResult(machine+"~", &result)
		candidate, err := ingest.PrepareCandidate(ctx, result, options)
		if err != nil {
			return nil, err
		}
		prepared, err := ingest.Finalize(ctx, candidate, options)
		if err != nil {
			return nil, err
		}
		if prepared.PlanUsage != nil && prepared.PlanUsage.CountedUnder != "" {
			prepared.PlanUsage.CountedUnder = machine + "~" + prepared.PlanUsage.CountedUnder
		}
		// An accepted revision replaces the complete message set even after
		// a valid rollback or compaction. Never append to the previous parse.
		writes = append(writes, db.SessionBatchWrite{
			Session: prepared.Session, Messages: prepared.Messages,
			UsageEvents: prepared.UsageEvents, PlanUsage: prepared.PlanUsage,
			SessionTotal: prepared.SessionTotal, ReplaceSessionTotal: true,
			Signals: prepared.Signals, Findings: prepared.Findings,
			DataVersion: db.CurrentDataVersion(), ReplaceMessages: true,
			ToolResultImages: &options.ToolResultImages, ResultsFiltered: true,
			KeepTrashedCopyOnlyOnPinLoss: true,
		})
	}
	return writes, nil
}
