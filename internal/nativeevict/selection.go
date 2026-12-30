package nativeevict

import (
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"time"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawcheckpoint"
	"go.kenn.io/agentsview/internal/raws3"
	"go.kenn.io/agentsview/internal/rawsync"
)

// Path is a locally discovered filename. Never construct a deletion target
// from a manifest, and never expose this field in a report.
type Candidate struct {
	Revision raws3.Revision
	Path     string
	Reason   string
	session  nativeSession
	rootUUID string
}

type nativeSession struct {
	provider parser.AgentType
	id       string
}

type nativeRoot struct {
	provider parser.AgentType
	path     string
}

// Selector belongs to one preview or locked apply. Roots and archive heads
// are fixed for the run. Eligibility and dependencies are checked before each move.
type Selector struct {
	checkpoint *rawcheckpoint.Store
	roots      map[nativeRoot]string
	latest     map[rawcheckpoint.SourceIdentity]raws3.Revision
	lineage    lineageCache
}

func NewSelector(ctx context.Context, checkpoint *rawcheckpoint.Store, deviceID string, revisions []raws3.Revision) (*Selector, error) {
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

	return &Selector{checkpoint: checkpoint, roots: roots, latest: latest, lineage: make(lineageCache)}, nil
}

// Select resolves the whole dependency graph. A recheck for one target still
// includes every unacknowledged or recently created file that could pin it.
func (s *Selector) Select(ctx context.Context, appCfg config.Config, selected []parser.Provider, target string) ([]Candidate, error) {
	if len(selected) == 0 {
		return nil, errors.New("select a native provider")
	}
	for _, p := range selected {
		switch p.Definition().Type {
		case parser.AgentClaude, parser.AgentCodex:
		default:
			return nil, errors.New("native eviction supports only Claude and Codex")
		}
	}

	uses := make(map[string]int)
	sessions := make(map[nativeSession]int)
	claudeRoots := make(map[string]int)
	var candidates []Candidate
	for _, item := range selected {
		discovery, err := parser.DiscoverRawCaptureSources(ctx, item)
		if err != nil || !discovery.Complete {
			return nil, errors.Join(ctx.Err(), errors.New("native source discovery incomplete"))
		}
		for _, src := range discovery.Sources {
			plan, supported, err := parser.ResolveRawCapturePlan(ctx, item, src)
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
			lineage, err := s.lineage.inspect(ctx, src.Provider, path)
			if err != nil {
				return nil, errors.Join(ctx.Err(), errors.New("cannot verify native session lineage"))
			}
			session := nativeSession{src.Provider, strings.ToLower(lineage.SessionID)}
			sessions[session]++
			for id := range lineage.RelatedIDs {
				sessions[nativeSession{src.Provider, id}]++
			}
			if lineage.RootUUID != "" {
				claudeRoots[lineage.RootUUID]++
			}
			if target != "" && path != target {
				continue
			}
			rootID := s.roots[nativeRoot{src.Provider, plan.ConfiguredRoot}]
			key := rawcheckpoint.SourceIdentity{Provider: src.Provider, ConfiguredRootID: rootID, SourceKey: plan.SourceKey}
			candidate := Candidate{Path: path, Revision: s.latest[key], session: session, rootUUID: lineage.RootUUID}
			candidate.Reason, err = nativeBlocker(ctx, appCfg, s.checkpoint, key, src, plan, candidate)
			if err != nil {
				return nil, err
			}
			if !lineage.Standalone && candidate.Reason == "" {
				candidate.Reason = "dependent transcript or unverified session identity"
			}
			candidates = append(candidates, candidate)
		}
	}
	for i := range candidates {
		c := &candidates[i]
		if c.Reason != "" {
			continue
		}
		if uses[c.Path] != 1 || sessions[c.session] != 1 || claudeRoots[c.rootUUID] > 1 {
			c.Reason = "shared dependency"
		}
	}
	return candidates, ctx.Err()
}

func nativeBlocker(ctx context.Context, cfg config.Config, checkpoint *rawcheckpoint.Store, key rawcheckpoint.SourceIdentity, src parser.SourceRef, plan parser.RawCapturePlan, c Candidate) (string, error) {
	if len(plan.Entries) != 1 || plan.Entries[0].LocalPath != c.Path || !plan.Entries[0].Appendable {
		return "multiple files or dependencies", nil
	}
	if !cfg.OwnsNativeTranscript(src.Provider, c.Path) {
		return "source belongs to another machine or ownership is unknown", nil
	}
	info, err := os.Lstat(src.DisplayPath)
	if err != nil {
		return "", errors.New("native source changed during selection")
	}
	if !info.Mode().IsRegular() || !parser.RawCapturePathWithin(plan.ConfiguredRoot, c.Path) {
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
		if !datedRollout(plan.ConfiguredRoot, c.Path) {
			return "Codex rollout path differs from native timestamp", nil
		}
	default:
		return "unsupported native provider", nil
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

type lineageCache map[string]*cachedLineage

type cachedLineage struct {
	provider parser.AgentType
	stamp    lineageStamp
	info     parser.NativeEvictionInfo
}

// Only reuse the parse when we can identify the exact local files, including
// an optional compressed sibling. This never substitutes for remote recovery
// or byte verification before and after detaching a file.
func (cache lineageCache) inspect(ctx context.Context, agent parser.AgentType, path string) (parser.NativeEvictionInfo, error) {
	sibling := agent == parser.AgentCodex && strings.HasSuffix(path, ".jsonl")
	before, reliable := stampLineage(ctx, path, sibling)
	if old := cache[path]; reliable && old != nil && old.provider == agent && old.stamp == before {
		return old.info, nil
	}
	delete(cache, path)
	info, err := inspectLineage(ctx, agent, path)
	if err != nil || !reliable {
		return info, err
	}
	if after, ok := stampLineage(ctx, path, sibling); !ok || before != after {
		return parser.NativeEvictionInfo{}, errors.New("source changed while reading native lineage")
	}
	cache[path] = &cachedLineage{provider: agent, stamp: before, info: info}
	return info, nil
}

// Raw discovery prefers the plain rollout while Codex compresses or resumes
// a session. Both copies can name parents even when the plain one is partial.
func inspectLineage(ctx context.Context, agent parser.AgentType, path string) (parser.NativeEvictionInfo, error) {
	info, err := parser.InspectNativeEviction(ctx, agent, path)
	if err != nil || agent != parser.AgentCodex || !strings.HasSuffix(path, ".jsonl") {
		return info, err
	}
	sibling := path + ".zst"
	st, err := os.Lstat(sibling)
	if errors.Is(err, os.ErrNotExist) {
		return info, nil
	}
	if err != nil || !st.Mode().IsRegular() {
		return info, errors.New("cannot verify compressed sibling")
	}
	other, err := parser.InspectNativeEviction(ctx, agent, sibling)
	if err != nil {
		return info, err
	}
	info.Standalone = false
	if info.RelatedIDs == nil {
		info.RelatedIDs = other.RelatedIDs
	} else {
		maps.Copy(info.RelatedIDs, other.RelatedIDs)
	}
	return info, nil
}

// Indexing also accepts flat archives and numeric directory names. Only
// remove originals in the canonical native date tree.
func datedRollout(root, path string) bool {
	rel, err := filepath.Rel(root, filepath.Dir(path))
	if err != nil {
		return false
	}
	day, err := time.Parse("2006/01/02", filepath.ToSlash(rel))
	return err == nil && strings.HasPrefix(filepath.Base(path), "rollout-"+day.Format("2006-01-02")+"T")
}
