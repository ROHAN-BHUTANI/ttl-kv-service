//go:build !windows && !linux && !darwin && !freebsd && !netbsd && !openbsd && !dragonfly

package wal

import (
	"errors"
	"os"
)

// On platforms without a lock implementation here, locking fails closed:
// LockDir returns ErrLockUnsupported and persistence must not be enabled.
func platformLock(*os.File) error   { return ErrLockUnsupported }
func platformUnlock(*os.File) error { return nil }

// SyncDir flushes the directory itself to stable storage.
func SyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	return errors.Join(syncErr, closeErr)
}
