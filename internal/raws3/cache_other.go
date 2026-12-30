//go:build !darwin && !linux

package raws3

import (
	"context"
	"errors"
	"os"
)

var errCacheUnsupported = errors.New("S3 cache management requires macOS or Linux")

func removeCacheDirs(context.Context, *os.Root, []string) error { return errCacheUnsupported }

func lockCache(*os.File) error { return errCacheUnsupported }

func cacheFileID(*os.File) (cacheIdentity, error) { return cacheIdentity{}, errCacheUnsupported }
