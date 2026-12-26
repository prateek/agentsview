package config

import (
	"errors"
	"os"
	"path/filepath"

	"go.kenn.io/agentsview/internal/parser"
)

// OwnsNativeTranscript checks the most specific configured machine label
// before releasing or removing original bytes. Directory identity matters
// on volumes with case folding, Unicode normalization or aliased roots.
func (c *Config) OwnsNativeTranscript(agent parser.AgentType, name string) bool {
	machines := c.SourceMachines[agent]
	if len(machines) == 0 {
		return true
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(name))
	if err != nil || !filepath.IsAbs(parent) {
		return false
	}
	var ancestors []os.FileInfo
	for {
		info, err := os.Stat(parent)
		if err != nil || !info.IsDir() {
			return false
		}
		ancestors = append(ancestors, info)
		next := filepath.Dir(parent)
		if next == parent {
			break
		}
		parent = next
	}
	best, local := len(ancestors), false
	for root, machine := range machines {
		info, err := os.Stat(root)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return false
		}
		for depth, dir := range ancestors {
			if depth > best {
				break
			}
			if !os.SameFile(dir, info) {
				continue
			}
			if depth < best {
				best, local = depth, true
			}
			local = local && machine == c.LocalSessionMachine()
			break
		}
	}
	return local
}
