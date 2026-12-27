package rawderive

import (
	"context"
	"errors"
	"path"

	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawsync"
)

// CaptureMembers identifies every session that could leave the machine in a
// capture, including other transcripts carried as replay or lineage inputs.
// The normal reader intentionally indexes only the primary source.
func (p *ProviderParser) CaptureMembers(ctx context.Context, m rawsync.CanonicalManifest, tree *Materialization) ([]parser.ParsedSession, error) {
	var members []parser.ParsedSession
	incomplete := errors.New("cannot verify the complete raw source membership")
	if p == nil || p.factories[m.Manifest.Provider] == nil {
		return nil, incomplete
	}
	// A complete parse of a shared store only covers discoverable sessions.
	// Even a single SQLite file can retain orphaned messages or deleted data.
	caps := p.factories[m.Manifest.Provider].Capabilities()
	if caps.RawCapture.Shape != parser.RawCaptureShapeFiles ||
		caps.Source.SharedContainerSource == parser.CapabilitySupported ||
		caps.Source.AppOwnedStore == parser.CapabilitySupported {
		return nil, incomplete
	}
	add := func(parsed ParsedManifest, err error) error {
		if err != nil {
			return err
		}
		out := parsed.Outcome
		if !out.ResultSetComplete || len(out.Results) == 0 || out.SkipReason != parser.SkipNone || len(out.ExcludedSessionIDs)+len(out.EmptyPlaceholderSessionIDs)+len(out.SourceErrors) != 0 {
			return incomplete
		}
		for _, r := range out.Results {
			s := r.Result.Session
			if s.ID == "" || s.IsTruncated || s.MalformedLines != 0 || r.DataVersion != parser.DataVersionCurrent || r.RetryReason != "" {
				return incomplete
			}
			members = append(members, s)
		}
		return nil
	}
	if len(m.Manifest.Entries) == 1 {
		if err := add(p.Parse(ctx, m, tree)); err != nil {
			return nil, err
		}
		return members, nil
	}
	if err := rawsync.ValidateCanonicalManifest(m); err != nil {
		return nil, err
	}
	switch m.Manifest.Provider {
	case parser.AgentClaude:
	case parser.AgentCodex:
		for _, entry := range m.Manifest.Entries {
			// A global title index has no workspace or complete session
			// membership proof. Never send it under an active local filter.
			if path.Base(entry.Path) == parser.CodexSessionIndexFilename {
				return nil, incomplete
			}
		}
	default:
		return nil, incomplete
	}
	ctx = parser.WithoutFilesystemProjectDiscovery(ctx)
	provider, _, sources, _, paths, err := p.prepareSource(ctx, m, tree, false)
	if err != nil {
		return nil, err
	}
	for _, source := range sources {
		if err := add(p.parseRawSnapshotSessions(ctx, provider, paths, tree, []parser.SourceRef{source})); err != nil {
			return nil, err
		}
	}
	if len(members) == 0 {
		return nil, incomplete
	}
	return members, nil
}
