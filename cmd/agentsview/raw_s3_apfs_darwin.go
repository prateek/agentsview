package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"

	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/rawselection"
	"golang.org/x/sys/unix"
)

var errAPFSSnapshot = errors.New("strict capture requires all selected roots and companions on one read-only APFS snapshot without symlinks")

// The caller compares mount identities before and after capture. The mount
// name is local and must stay out of the snapshot record and diagnostics.
func validateAPFSSnapshot(ctx context.Context, selected []rawselection.BackfillProvider) (string, error) {
	return checkAPFSInputs(ctx, selected, unix.Statfs)
}

func checkAPFSInputs(ctx context.Context, selected []rawselection.BackfillProvider, statfs func(string, *unix.Statfs_t) error) (string, error) {
	var mount string
	check := func(path string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		resolved, err := filepath.EvalSymlinks(path)
		var st unix.Statfs_t
		const required = unix.MNT_RDONLY | unix.MNT_SNAPSHOT
		if err != nil || resolved != filepath.Clean(path) || statfs(path, &st) != nil ||
			unix.ByteSliceToString(st.Fstypename[:]) != "apfs" || st.Flags&required != required {
			return errAPFSSnapshot
		}
		id := fmt.Sprintf("%v\x00%s\x00%s", st.Fsid.Val, unix.ByteSliceToString(st.Mntfromname[:]), unix.ByteSliceToString(st.Mntonname[:]))
		if mount != "" && mount != id {
			return errAPFSSnapshot
		}
		mount = id
		return nil
	}
	for _, item := range selected {
		if item.Provider == nil || len(item.ConfiguredRoots) == 0 {
			return "", errAPFSSnapshot
		}
		switch item.Provider.Definition().Type {
		case parser.AgentClaude, parser.AgentCodex:
		default:
			return "", errors.New("strict APFS capture supports only Claude and Codex")
		}
		for _, entry := range item.ConfigEntries {
			if err := check(entry); err != nil {
				return "", err
			}
		}
		for _, root := range item.ConfiguredRoots {
			// Reject mount crossings even in directories with no discovered files.
			err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
				if err != nil || d.Type()&fs.ModeSymlink != 0 || (path == root && !d.IsDir()) {
					return errAPFSSnapshot
				}
				if d.IsDir() {
					return check(path)
				}
				return ctx.Err()
			})
			if err != nil {
				return "", err
			}
		}
		provider := apfsCapturePlanner{Provider: item.Provider, check: check}
		complete, err := parser.StreamRawCaptureSources(ctx, item.Provider, func(source parser.SourceRef) error {
			_, supported, err := parser.ResolveRawCapturePlan(ctx, provider, source)
			if err != nil || !supported {
				return errAPFSSnapshot
			}
			return nil
		})
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		if err != nil || !complete {
			return "", errAPFSSnapshot
		}
	}
	if mount == "" {
		return "", errAPFSSnapshot
	}
	return mount, nil
}

// Inspect original spellings before ResolveRawCapturePlan follows symlinks.
// A provider can include companions outside its configured discovery roots.
type apfsCapturePlanner struct {
	parser.Provider
	check func(string) error
}

func (p apfsCapturePlanner) PlanRawCapture(ctx context.Context, source parser.SourceRef) (parser.RawCapturePlan, error) {
	planner, ok := p.Provider.(parser.RawCaptureProvider)
	if !ok {
		return parser.RawCapturePlan{}, errAPFSSnapshot
	}
	plan, err := planner.PlanRawCapture(ctx, source)
	if err != nil {
		return parser.RawCapturePlan{}, err
	}
	for _, root := range append([]string{plan.ConfiguredRoot, plan.CaptureRoot}, plan.SidecarRoots...) {
		if err := p.check(root); err != nil {
			return parser.RawCapturePlan{}, err
		}
	}
	for _, entry := range plan.Entries {
		if err := p.check(entry.LocalPath); err != nil {
			return parser.RawCapturePlan{}, err
		}
	}
	return plan, nil
}
