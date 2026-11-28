package wal

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// LockFileName is the file inside the data directory that is locked while a
// process owns the log.
const LockFileName = "LOCK"

var (
	// ErrLocked means another process (or another handle in this process) already
	// owns the directory.
	ErrLocked = errors.New("wal: directory is locked by another process")
	// ErrLockUnsupported means this platform has no exclusive file lock
	// implementation here. Persistence must not run without one, so callers fail
	// rather than continue unprotected.
	ErrLockUnsupported = errors.New("wal: exclusive directory locking is not supported on this platform")
)

// Platform hooks (dirlock_unix.go, dirlock_windows.go, dirlock_other.go).
// Variables so that tests can inject failures.
var (
	lockFile   = platformLock
	unlockFile = platformUnlock
)

// DirLock is an exclusive, process-level lock on a data directory. It is an
// operating-system advisory/handle lock on the file LockFileName, so the system
// releases it automatically when the process exits or is killed: a crash never
// leaves a stale lock behind.
type DirLock struct {
	mu sync.Mutex
	f  *os.File
}

// LockDir takes an exclusive lock on dir without waiting. It creates the lock
// file if needed. It returns an error wrapping ErrLocked if the lock is held
// elsewhere, and one wrapping ErrLockUnsupported on platforms without an
// implementation.
func LockDir(dir string) (*DirLock, error) {
	path := filepath.Join(dir, LockFileName)
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, fmt.Errorf("wal: opening lock file: %w", err)
	}
	if err := lockFile(f); err != nil {
		f.Close()
		if errors.Is(err, ErrLocked) {
			return nil, fmt.Errorf("%w: %s", ErrLocked, path)
		}
		return nil, fmt.Errorf("wal: locking %s: %w", path, err)
	}
	return &DirLock{f: f}, nil
}

// Unlock releases the lock. It is safe to call more than once.
func (l *DirLock) Unlock() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.f == nil {
		return nil
	}
	f := l.f
	l.f = nil
	return errors.Join(unlockFile(f), f.Close())
}
