package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawcheckpoint"
	"go.kenn.io/agentsview/internal/raws3"
	"go.kenn.io/agentsview/internal/rawsync"
)

// Path is a locally discovered filename. Never construct a deletion target
// from a manifest, and never expose this field in a report.
type nativeCandidate struct {
	Revision raws3.Revision
	Path     string
	Reason   string
}

type nativeRoot struct {
	provider parser.AgentType
	path     string
}

// selectNativeFiles resolves the whole local dependency graph before returning
// any candidates. An unacknowledged child can still pin a parent's transcript.
// The caller must independently verify recovery, age, file identity and bytes
// and enforce writer exclusion during removal.
func selectNativeFiles(ctx context.Context, appCfg config.Config, providers []string, deviceID string, revisions []raws3.Revision) ([]nativeCandidate, error) {
	if len(providers) == 0 {
		return nil, errors.New("select a native provider")
	}
	selected, err := selectRawSyncBackfillProviders(appCfg, providers)
	if err != nil {
		return nil, err
	}
	for _, p := range selected {
		switch p.Provider.Definition().Type {
		case parser.AgentClaude, parser.AgentCodex:
		default:
			return nil, errors.New("native eviction supports only Claude and Codex")
		}
	}

	checkpoint, err := rawcheckpoint.OpenReadOnly(ctx, rawSyncCheckpointPath(appCfg.DataDir))
	if err != nil {
		return nil, errors.New("native eviction requires the original writer checkpoint")
	}
	defer checkpoint.Close()
	evidence, err := checkpoint.ArchiveEvidence(ctx)
	if err != nil || deviceID == "" || evidence.DeviceID != deviceID {
		return nil, errors.New("cannot verify the original archive writer")
	}
	roots := make(map[nativeRoot]string)
	for _, root := range evidence.Roots {
		roots[nativeRoot{parser.AgentType(root.Provider), root.LocalPath}] = root.ID
	}
	latest := make(map[rawcheckpoint.SourceIdentity]raws3.Revision)
	for _, rev := range revisions {
		if !rev.Latest {
			continue
		}
		m := rev.Manifest
		key := rawcheckpoint.SourceIdentity{Provider: m.Provider, ConfiguredRootID: m.ConfiguredRootID, SourceKey: m.SourceKey}
		if _, ok := latest[key]; ok {
			return nil, errors.New("ambiguous latest archive revision")
		}
		latest[key] = rev
	}

	uses := make(map[string]int)
	threads := make(map[string]int)
	var candidates []nativeCandidate
	for _, item := range selected {
		discovery, err := parser.DiscoverRawCaptureSources(ctx, item.Provider)
		if err != nil || !discovery.Complete {
			return nil, errors.Join(ctx.Err(), errors.New("native source discovery incomplete"))
		}
		for _, src := range discovery.Sources {
			plan, supported, err := parser.ResolveRawCapturePlan(ctx, item.Provider, src)
			if err != nil || !supported {
				return nil, errors.Join(ctx.Err(), errors.New("cannot establish native source dependencies"))
			}
			for _, entry := range plan.Entries {
				uses[entry.LocalPath]++
			}
			path, err := filepath.EvalSymlinks(src.DisplayPath)
			if err != nil {
				return nil, errors.New("native source changed during discovery")
			}
			dependent, err := parser.NativeEvictionDependency(ctx, src.Provider, path)
			if err != nil {
				return nil, errors.Join(ctx.Err(), errors.New("cannot verify native session lineage"))
			}
			if src.Provider == parser.AgentCodex {
				threads[nativeThread(path)]++
			}
			rootID := roots[nativeRoot{src.Provider, plan.ConfiguredRoot}]
			key := rawcheckpoint.SourceIdentity{Provider: src.Provider, ConfiguredRootID: rootID, SourceKey: plan.SourceKey}
			candidate := nativeCandidate{Path: path, Revision: latest[key]}
			candidate.Reason, err = nativeBlocker(ctx, checkpoint, key, src, plan, candidate)
			if err != nil {
				return nil, err
			}
			if dependent {
				candidate.Reason = "dependent transcript"
			}
			candidates = append(candidates, candidate)
		}
	}
	for i := range candidates {
		c := &candidates[i]
		if c.Reason != "" {
			continue
		}
		if uses[c.Path] != 1 {
			c.Reason = "shared dependency"
		} else if c.Revision.Manifest.Provider == parser.AgentCodex && threads[nativeThread(c.Path)] != 1 {
			c.Reason = "multiple Codex rollouts for this thread"
		}
	}
	return candidates, ctx.Err()
}

func nativeThread(path string) string {
	return parser.CodexThreadIDFromSessionKey(parser.CodexSessionUUIDFromPath(path))
}

func nativeBlocker(ctx context.Context, checkpoint *rawcheckpoint.Store, key rawcheckpoint.SourceIdentity, src parser.SourceRef, plan parser.RawCapturePlan, c nativeCandidate) (string, error) {
	if len(plan.Entries) != 1 || plan.Entries[0].LocalPath != c.Path || !plan.Entries[0].Appendable {
		return "multiple files or dependencies", nil
	}
	info, err := os.Lstat(src.DisplayPath)
	if err != nil || !info.Mode().IsRegular() || !parser.RawCapturePathWithin(plan.ConfiguredRoot, c.Path) {
		return "unsafe native path", nil
	}
	if !strings.HasSuffix(c.Path, ".jsonl") {
		return "unsupported transcript layout", nil
	}
	switch src.Provider {
	case parser.AgentClaude:
		// Subagent files can be separate raw sources, outside their owning
		// transcript's capture plan. Never split a provider-owned directory.
		if strings.HasPrefix(filepath.Base(c.Path), "agent-") || filepath.Dir(filepath.Dir(c.Path)) != plan.ConfiguredRoot {
			return "Claude subagent or nested transcript", nil
		}
		if _, err := os.Lstat(strings.TrimSuffix(c.Path, ".jsonl")); !errors.Is(err, os.ErrNotExist) {
			return "Claude companion directory", nil
		}
	case parser.AgentCodex:
		if id := parser.CodexSessionUUIDFromPath(c.Path); id == "" || nativeThread(c.Path) != id {
			return "Codex page or unknown rollout", nil
		}
		if _, err := os.Lstat(c.Path + ".zst"); !errors.Is(err, os.ErrNotExist) {
			return "duplicate compressed rollout", nil
		}
	}

	rev := c.Revision
	if key.ConfiguredRootID == "" || rev.ID == "" {
		return "no current archive receipt", nil
	}
	m := rev.Manifest
	if m.Kind != rawsync.ManifestSnapshot || len(m.Entries) != 1 || m.Entries[0].Path != plan.Entries[0].Path {
		return "archive layout differs from current source", nil
	}
	base, found, err := checkpoint.CaptureBase(ctx, key)
	if err != nil {
		return "", errors.New("cannot inspect native capture checkpoint")
	}
	if !found || base.PermanentlyRejected || base.Kind != m.Kind || base.CaptureID != m.CaptureID ||
		base.Head.ManifestID != rev.ID || base.Head.Receipt != rev.ID || base.Head.Generation != rev.Generation {
		return "unacknowledged or superseded capture", nil
	}
	return "", nil
}
