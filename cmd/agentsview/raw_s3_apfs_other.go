//go:build !darwin

package main

import (
	"context"
	"errors"

	"go.kenn.io/agentsview/internal/rawselection"
)

func validateAPFSSnapshot(context.Context, []rawselection.BackfillProvider) (string, error) {
	return "", errors.New("strict APFS snapshot capture requires macOS")
}
