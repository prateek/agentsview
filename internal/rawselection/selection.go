// Package rawselection resolves local capture roots for raw sync watch and backfill.
package rawselection

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/pathutil"
	"go.kenn.io/agentsview/internal/s3reader"
	syncpkg "go.kenn.io/agentsview/internal/sync"
)

// Watch resolves eligible providers and merges scopes that share a filesystem watch.
func Watch(
	ctx context.Context,
	cfg config.Config,
	selected ...string,
) ([]parser.Provider, []syncpkg.WatchRoot, error) {
	var providers []parser.Provider
	rootIndex := make(map[string]int)
	var roots []syncpkg.WatchRoot
	for _, factory := range cfg.LocalProviderFactories() {
		if factory.Capabilities().RawCapture.Support != parser.CapabilitySupported {
			continue
		}
		def := factory.Definition()
		if len(selected) > 0 && !slices.Contains(selected, string(def.Type)) {
			continue
		}
		providerConfig, err := providerConfig(ctx, cfg, def.Type)
		if err != nil {
			return nil, nil, err
		}
		configuredRoots := providerConfig.Roots
		if len(configuredRoots) == 0 {
			continue
		}
		provider := factory.NewProvider(providerConfig)
		watchRoots, err := parser.ResolveWatchRoots(ctx, provider)
		if err != nil {
			return nil, nil, fmt.Errorf("raw-sync watch roots for %s: %w", def.Type, err)
		}
		providers = append(providers, provider)
		for _, planned := range watchRoots {
			path := filepath.Clean(planned.Path)
			info, statErr := os.Stat(path)
			exists := statErr == nil && info != nil && info.IsDir()
			if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
				return nil, nil, fmt.Errorf("raw-sync inspect watch root: %w", statErr)
			}
			scope := syncpkg.WatchScope{
				Agent:   string(def.Type),
				SyncDir: configuredRootForPath(configuredRoots, path),
			}
			if index, found := rootIndex[path]; found {
				if index < 0 || index >= len(roots) {
					return nil, nil, errors.New("raw-sync watch root index is invalid")
				}
				root := &roots[index]
				root.MaxDepth = syncpkg.MergeWatchDepth(
					root.Recursive, root.MaxDepth, planned.Recursive, planned.MaxDepth,
				)
				root.ExtraDirectories = syncpkg.MergeExtraDirectories(
					root.ExtraDirectories, planned.ExtraDirectories,
				)
				root.Recursive = root.Recursive || planned.Recursive
				root.Exists = root.Exists || exists
				if !slices.Contains(root.Scopes, scope) {
					root.Scopes = append(root.Scopes, scope)
				}
				continue
			}
			rootIndex[path] = len(roots)
			roots = append(roots, syncpkg.WatchRoot{
				Path: path, Recursive: planned.Recursive, Exists: exists,
				MaxDepth: syncpkg.MergeWatchDepth(
					planned.Recursive, planned.MaxDepth, false, 0,
				),
				ExtraDirectories: syncpkg.MergeExtraDirectories(nil, planned.ExtraDirectories),
				Scopes:           []syncpkg.WatchScope{scope},
			})
		}
	}
	return providers, roots, nil
}

// providerConfig builds the provider configuration raw sync captures
// with. Watch and backfill share it so both see roots in the same order, which
// decides the owning root of a file under overlapping roots.
func providerConfig(ctx context.Context, cfg config.Config, agent parser.AgentType) (parser.ProviderConfig, error) {
	roots := FilesystemRoots(cfg.ResolveDirs(agent))
	for index, root := range roots {
		absoluteRoot, err := filepath.Abs(root)
		if err != nil {
			return parser.ProviderConfig{}, fmt.Errorf("could not resolve a %s provider root", agent)
		}
		roots[index] = absoluteRoot
	}
	if agent == parser.AgentHermes {
		roots = hermesRoots(roots, cfg.ProviderMetadata[agent])
	}
	if err := s3reader.CheckCaptureRoots(ctx, cfg.DataDir, roots); err != nil {
		return parser.ProviderConfig{}, err
	}
	return parser.ProviderConfig{
		Roots: roots, Machine: cfg.LocalSessionMachine(),
		SourceMachines:            cfg.SourceMachines[agent],
		RawCaptureHermesSpellings: agent == parser.AgentHermes,
	}, nil
}

// hermesRoots restores, per recorded spelling, the selector that
// configuration resolved away, so each role has its own string. A .../state.db
// stays that file under its resolved parent (an unresolvable parent keeps the
// spelling). A bare .../sessions linking outside its home selects the home's
// state.db; one inside stays <home>/sessions, link leaf kept. A container that
// collides with a real bare sessions root keeps its lexical selector. Any other
// spelling keeps the resolved root unless that string would read as another
// role, and then selects <root>/state.db. Local parsing keeps configured roots.
func hermesRoots(roots []string, spellings map[string][]string) []string {
	out := make([]string, 0, len(roots))
	add := func(root string) {
		if !slices.Contains(out, root) {
			out = append(out, root)
		}
	}
	for _, root := range roots {
		names := spellings[root]
		if len(names) == 0 {
			add(root)
			continue
		}
		containerSpelled := slices.ContainsFunc(names, parser.IsHermesProfilesContainerPath)
		collides := parser.HermesRawContainerCollides(root, names)
		for _, spelling := range names {
			name := filepath.Base(spelling)
			home, err := pathutil.ResolveAbsolute(filepath.Dir(spelling))
			switch {
			case name == "state.db" && err != nil:
				add(spelling)
			case name == "state.db",
				name == "sessions" && err == nil && !parser.RawCapturePathWithin(home, root):
				// The selector keeps this directory as the home, named sessions or not.
				add(filepath.Join(home, "state.db"))
			case name == "sessions" && err == nil,
				collides && parser.IsHermesProfilesContainerPath(spelling):
				// Bare: the parent is the home. A colliding container keeps its
				// lexical selector, since a real bare sessions dir selects root.
				add(parser.HermesRawSelector(spelling))
			case name == "sessions" || parser.IsHermesProfilesContainerPath(spelling):
				add(root)
			case containerSpelled || parser.IsHermesProfilesContainerPath(root) ||
				filepath.Base(root) == "sessions" || filepath.Base(root) == "state.db":
				add(filepath.Join(root, "state.db"))
			default:
				add(root)
			}
		}
	}
	return out
}

func FilesystemRoots(roots []string) []string {
	return slices.DeleteFunc(append([]string(nil), roots...), func(root string) bool {
		return root == "" || IsS3(root)
	})
}

func IsS3(root string) bool {
	return strings.HasPrefix(strings.ToLower(root), "s3://")
}

func configuredRootForPath(configuredRoots []string, watchPath string) string {
	best := ""
	for _, candidate := range configuredRoots {
		candidate = filepath.Clean(candidate)
		relative, err := filepath.Rel(candidate, watchPath)
		if err != nil || relative == ".." || strings.HasPrefix(
			relative, ".."+string(filepath.Separator),
		) {
			continue
		}
		if len(candidate) > len(best) {
			best = candidate
		}
	}
	if best != "" {
		return best
	}
	return watchPath
}
