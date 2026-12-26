//go:build !darwin && !linux

package raws3

import (
	"errors"
	"os"
)

var errCacheUnsupported = errors.New("S3 cache management requires macOS or Linux")

func lockCache(*os.File) error { return errCacheUnsupported }

func cacheFileID(*os.File) (cacheIdentity, error) { return cacheIdentity{}, errCacheUnsupported }
