//go:build windows

package wal

import (
	"errors"
	"os"
	"syscall"
	"unsafe"
)

var (
	modkernel32      = syscall.NewLazyDLL("kernel32.dll")
	procLockFileEx   = modkernel32.NewProc("LockFileEx")
	procUnlockFileEx = modkernel32.NewProc("UnlockFileEx")
)

const (
	lockfileFailImmediately = 0x1
	lockfileExclusiveLock   = 0x2
	errorLockViolation      = syscall.Errno(33) // ERROR_LOCK_VIOLATION
)

// platformLock takes an exclusive LockFileEx lock on the first byte of f without
// waiting. Windows locks belong to the handle, so a second handle (in this or
// any other process) fails with ERROR_LOCK_VIOLATION. The system releases the
// lock when the handle is closed or the process terminates.
func platformLock(f *os.File) error {
	ol := new(syscall.Overlapped)
	r1, _, err := procLockFileEx.Call(f.Fd(), lockfileExclusiveLock|lockfileFailImmediately, 0, 1, 0, uintptr(unsafe.Pointer(ol)))
	if r1 != 0 {
		return nil
	}
	if errors.Is(err, errorLockViolation) {
		return ErrLocked
	}
	return err
}

func platformUnlock(f *os.File) error {
	ol := new(syscall.Overlapped)
	r1, _, err := procUnlockFileEx.Call(f.Fd(), 0, 1, 0, uintptr(unsafe.Pointer(ol)))
	if r1 != 0 {
		return nil
	}
	return err
}

// SyncDir checks that dir exists. Windows has no way to flush a directory, so
// the durability of a newly created file's directory entry is weaker here than
// on Unix: it is whatever NTFS journaling provides. This is a documented
// limitation. wal.Rename compensates for the rename step of a compaction with
// MOVEFILE_WRITE_THROUGH; the creation of the very first log has no such help.
// None of this has been exercised across a power loss on any platform.
func SyncDir(dir string) error {
	fi, err := os.Stat(dir)
	if err != nil {
		return err
	}
	if !fi.IsDir() {
		return &os.PathError{Op: "syncdir", Path: dir, Err: errors.New("not a directory")}
	}
	return nil
}
