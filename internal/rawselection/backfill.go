package rawselection

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawcheckpoint"
)

// BackfillProvider carries the original selectors as well as resolved capture roots.
type BackfillProvider struct {
	Provider parser.Provider
	// ConfigEntries are the configured paths; ConfiguredRoots are the
	// provider's normalized capture roots resolved from them.
	ConfigEntries   []string
	ConfiguredRoots []string
	factory         parser.ProviderFactory
	config          parser.ProviderConfig
}

// Backfill selects raw-capable local providers by name.
func Backfill(
	ctx context.Context,
	cfg config.Config,
	names []string,
) ([]BackfillProvider, error) {
	names = append([]string(nil), names...)
	for index := range names {
		names[index] = strings.ToLower(strings.TrimSpace(names[index]))
	}
	slices.Sort(names)
	names = slices.Compact(names)
	factories := make(map[parser.AgentType]parser.ProviderFactory)
	for _, factory := range cfg.LocalProviderFactories() {
		factories[factory.Definition().Type] = factory
	}
	selected := make([]BackfillProvider, 0, len(names))
	for _, name := range names {
		typ := parser.AgentType(name)
		factory, ok := factories[typ]
		if !ok {
			return nil, errors.New("selected provider is not configured")
		}
		if factory.Capabilities().RawCapture.Support != parser.CapabilitySupported {
			return nil, errors.New("selected provider does not support raw capture")
		}
		providerConfig, err := providerConfig(ctx, cfg, typ)
		if err != nil {
			return nil, err
		}
		entries := slices.Clone(providerConfig.Roots)
		provider := factory.NewProvider(providerConfig)
		// Bind the provider's normalized roots, such as a Goose home resolved
		// to its sessions directory, so capture plans fall inside the selection.
		roots := entries
		if normalized, ok := provider.(interface{ ConfiguredRoots() []string }); ok {
			roots = FilesystemRoots(normalized.ConfiguredRoots())
		}
		if roots, err = uniqueRoots(roots); err != nil {
			return nil, err
		}
		if len(roots) == 0 {
			return nil, errors.New("selected provider has no configured filesystem roots")
		}
		selected = append(selected, BackfillProvider{
			Provider: provider, ConfigEntries: entries, ConfiguredRoots: roots,
			factory: factory, config: providerConfig,
		})
	}
	return selected, nil
}

// uniqueRoots keeps the provider's root order, which decides
// the owning root of a file under overlapping roots.
func uniqueRoots(roots []string) ([]string, error) {
	unique := make([]string, 0, len(roots))
	for _, root := range roots {
		absolute, err := filepath.Abs(root)
		if err != nil {
			return nil, errors.New("could not resolve a selected provider root")
		}
		absolute = filepath.Clean(absolute)
		if !slices.Contains(unique, absolute) {
			unique = append(unique, absolute)
		}
	}
	return unique, nil
}

// Bind pins a new run or restores the saved roots into the selected providers.
func Bind(
	ctx context.Context,
	store *rawcheckpoint.Store,
	spec rawcheckpoint.BackfillRunSpec,
	selected []BackfillProvider,
) (rawcheckpoint.BackfillRunSpec, error) {
	for _, item := range selected {
		typ := item.Provider.Definition().Type
		spec.Providers = append(spec.Providers, typ)
		for _, entry := range item.ConfigEntries {
			spec.Entries = append(spec.Entries, rawcheckpoint.BackfillEntry{
				Provider: typ, Path: entry, Target: hermesEntryTarget(item.Provider, entry),
			})
		}
	}
	// An existing run selects its saved roots; BeginBackfill rejects it if the
	// config entries changed.
	if _, err := store.BackfillProgress(ctx, spec.RunID); err == nil {
		for index := range selected {
			roots, err := resumeProvider(ctx, store, spec.RunID, &selected[index])
			if err != nil {
				return rawcheckpoint.BackfillRunSpec{}, err
			}
			spec.Roots = append(spec.Roots, roots...)
		}
		return spec, nil
	}
	for index := range selected {
		item := &selected[index]
		typ := item.Provider.Definition().Type
		var roots []rawcheckpoint.BackfillRoot
		for _, path := range item.ConfiguredRoots {
			projectPath, err := parser.RawCaptureProjectPath(item.Provider, path)
			if err != nil {
				return rawcheckpoint.BackfillRunSpec{}, fmt.Errorf(
					"a configured %s project registry could not be read or decoded; repair projects.json and retry: %w",
					typ, rawcheckpoint.ErrConfiguredRootUnavailable,
				)
			}
			root, err := store.ResolveConfiguredRoot(ctx, typ, path)
			if errors.Is(err, rawcheckpoint.ErrConfiguredRootUnavailable) {
				return rawcheckpoint.BackfillRunSpec{}, fmt.Errorf(
					"a configured %s root is unavailable; mount it or remove it "+
						"from the configuration: %w", typ, err,
				)
			}
			if err != nil {
				return rawcheckpoint.BackfillRunSpec{}, rawcheckpoint.ErrBackfillIncomplete
			}
			roots = append(roots, rawcheckpoint.BackfillRoot{
				ConfiguredRoot: root, ProjectPath: projectPath,
				HermesProfilesContainer: hermesProfilesContainerRoot(item.Provider, path),
			})
		}
		spec.Roots = append(spec.Roots, bindProviderRoots(item, roots)...)
	}
	return spec, nil
}

// hermesProfilesContainerRoot asks the provider, which knows the root's
// configured spelling, whether a Hermes root is a profiles container.
func hermesProfilesContainerRoot(provider parser.Provider, root string) bool {
	container, ok := provider.(interface{ IsHermesProfilesContainerRoot(string) bool })
	return ok && container.IsHermesProfilesContainerRoot(root)
}

// resumeProvider uses the saved roots and project metadata even
// when a registry or symlink has changed since the run started.
func resumeProvider(
	ctx context.Context,
	store *rawcheckpoint.Store,
	runID string,
	item *BackfillProvider,
) ([]rawcheckpoint.BackfillSelection, error) {
	providerType := item.Provider.Definition().Type
	stored, err := store.BackfillRoots(ctx, runID, providerType)
	if err != nil {
		return nil, rawcheckpoint.ErrBackfillConflict
	}
	if providerType == parser.AgentHermes {
		// A different spelling can change a directory's role while resolving
		// to the same saved path. Explicit-only selectors never fan out,
		// including when an older run saved a true container flag.
		selectedDirs := hermesPlainEntryDirs(item.ConfigEntries)
		for _, root := range stored {
			if selectedDirs[filepath.Clean(root.LocalPath)] &&
				root.HermesProfilesContainer != hermesProfilesContainerRoot(item.Provider, root.LocalPath) {
				return nil, rawcheckpoint.ErrBackfillConflict
			}
		}
	}
	return bindProviderRoots(item, stored), nil
}

// bindProviderRoots rebuilds the provider from the selected
// roots. A Hermes provider keeps each configured selector verbatim, since a
// selector's string carries its role; the selection pins each plain or bare
// selector to its directory, so an unchanged selection cannot move to another
// selected root. Selectors of one physical root share its saved root, and a
// container selector keeps the root's container flag.
func bindProviderRoots(item *BackfillProvider, roots []rawcheckpoint.BackfillRoot) []rawcheckpoint.BackfillSelection {
	selection := make([]rawcheckpoint.BackfillSelection, 0, len(roots))
	providerConfig := item.config.Clone()
	providerConfig.RawCaptureProjectDirs = make(map[string]string)
	providerConfig.RawCaptureHermesProfilesContainerRoots = make(map[string]bool)
	index := make(map[string]int, len(roots))
	localRoots := make([]string, 0, len(roots))
	for _, root := range roots {
		if _, seen := index[root.ID]; !seen {
			index[root.ID] = len(selection)
			selection = append(selection, rawcheckpoint.BackfillSelection{
				Provider: root.Provider, ConfiguredRootID: root.ID, ProjectPath: root.ProjectPath,
			})
			localRoots = append(localRoots, root.LocalPath)
		}
		if root.HermesProfilesContainer {
			selection[index[root.ID]].HermesProfilesContainer = true
			providerConfig.RawCaptureHermesProfilesContainerRoots[root.LocalPath] = true
		}
		if root.ProjectPath != "" {
			providerConfig.RawCaptureProjectDirs[root.LocalPath] = root.ProjectPath
		}
	}
	providerConfig.Roots = slices.Clone(localRoots)
	if item.Provider.Definition().Type == parser.AgentHermes {
		providerConfig.Roots = hermesBoundEntries(item.ConfigEntries, localRoots)
	}
	if item.factory != nil {
		item.Provider = item.factory.NewProvider(providerConfig)
		item.ConfiguredRoots = localRoots
	}
	return selection
}

// hermesBoundEntries keeps the configured selectors whose directory is a
// selected root. A saved root no selector names, such as one whose link was
// retargeted since the run began, stays selected as itself, so the provider
// never reaches the new target; the changed entries refuse the run.
func hermesBoundEntries(entries, roots []string) []string {
	saved := make(map[string]bool, len(roots))
	for _, root := range roots {
		saved[filepath.Clean(root)] = true
	}
	claimed := make(map[string]bool, len(roots))
	bound := make([]string, 0, len(entries))
	for _, entry := range entries {
		if dir := hermesEntryDir(entry); saved[dir] {
			claimed[dir] = true
			bound = append(bound, entry)
		}
	}
	for _, root := range roots {
		if !claimed[filepath.Clean(root)] {
			bound = append(bound, root)
		}
	}
	return bound
}

// hermesEntryDir is the physical directory a Hermes entry selects: the parent
// of a .../state.db, otherwise the entry itself, with links resolved.
func hermesEntryDir(entry string) string {
	dir := entry
	if filepath.Base(entry) == "state.db" {
		dir = filepath.Dir(entry)
	}
	if canonical, err := filepath.EvalSymlinks(dir); err == nil {
		dir = canonical
	}
	return filepath.Clean(dir)
}

// hermesPlainEntryDirs lists the directories selected by entries other than an
// explicit .../state.db. Saved roots hold only the directory, and the run's
// config entries, which resume must match, keep each spelling.
func hermesPlainEntryDirs(entries []string) map[string]bool {
	dirs := make(map[string]bool, len(entries))
	for _, entry := range entries {
		if filepath.Base(entry) != "state.db" {
			dirs[hermesEntryDir(entry)] = true
		}
	}
	return dirs
}

// hermesEntryTarget pins a Hermes entry that selects a plain or bare home to
// the directory it resolves to. The entry string alone cannot say which of
// several roles a saved value held, or where a link led. An explicit
// .../state.db and a profiles container already spelled as its canonical
// directory stay unpinned: their entry and saved flag already prove their role,
// so runs saved before the pin resume only for them, and every other earlier
// Hermes selection needs a new run ID. A container selected by a link is pinned
// like any other link.
func hermesEntryTarget(provider parser.Provider, entry string) string {
	if provider.Definition().Type != parser.AgentHermes ||
		filepath.Base(entry) == "state.db" {
		return ""
	}
	dir := hermesEntryDir(entry)
	if hermesProfilesContainerSelector(provider, entry) && dir == filepath.Clean(entry) {
		return ""
	}
	return dir
}

// hermesProfilesContainerSelector asks the provider whether this one selector,
// not another selector of the same directory, is a profiles container.
func hermesProfilesContainerSelector(provider parser.Provider, selector string) bool {
	container, ok := provider.(interface{ IsHermesProfilesContainerSelector(string) bool })
	return ok && container.IsHermesProfilesContainerSelector(selector)
}
