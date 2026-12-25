//go:build !darwin

package main

import (
	"context"
	"errors"
)

func validateAPFSSnapshot(context.Context, []rawSyncBackfillProvider) (string, error) {
	return "", errors.New("strict APFS snapshot capture requires macOS")
}
