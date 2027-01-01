// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

// Package utils holds small helpers that several packages share.
package utils

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
)

// A file that is written and renamed is in the memory of the system first. A
// power cut within the next seconds can lose it, or leave it empty. What is
// deleted or confirmed elsewhere because the file exists needs both on the
// disk before: the file, and its name in the directory.

// syncsAtOnce is how many files are forced to the disk at the same time. The
// file system stores several in one go, so a batch takes little longer than
// one file.
const syncsAtOnce = 8

// SyncPaths forces files and directories to the disk.
func SyncPaths(paths ...string) error {
	var (
		wg   sync.WaitGroup
		slot = make(chan struct{}, syncsAtOnce)
		errs = make([]error, len(paths))
	)
	for i, p := range paths {
		slot <- struct{}{}
		wg.Go(func() {
			defer func() { <-slot }()
			errs[i] = syncPath(p)
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

func syncPath(path string) error {
	f, err := os.Open(path) //nolint:gosec // a path the caller wrote
	if err != nil {
		return fmt.Errorf("sync: %w", err)
	}
	if runtime.GOOS == "windows" {
		return f.Close() // it syncs only what is open for writing, and no directory
	}
	if err = errors.Join(f.Sync(), f.Close()); err != nil {
		return fmt.Errorf("sync %s: %w", path, err)
	}
	return nil
}

// MkdirAllSynced makes dir, below root, and forces the names of the new
// directories to the disk. It costs one lookup when dir exists.
func MkdirAllSynced(root, dir string, perm os.FileMode) error {
	if info, err := os.Stat(dir); err == nil && info.IsDir() {
		return nil
	}
	if err := os.MkdirAll(dir, perm); err != nil {
		return err
	}
	var parents []string
	root = filepath.Clean(root)
	for d := filepath.Clean(dir); d != root && filepath.Dir(d) != d; {
		d = filepath.Dir(d)
		parents = append(parents, d)
	}
	return SyncPaths(parents...)
}
