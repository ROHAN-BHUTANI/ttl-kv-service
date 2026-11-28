//go:build windows

package wal

import (
	"os"
	"syscall"
	"unsafe"
)

var procMoveFileExW = modkernel32.NewProc("MoveFileExW")

const (
	movefileReplaceExisting = 0x1
	movefileWriteThrough    = 0x8
)

// rename replaces newpath with oldpath using MoveFileExW with
// MOVEFILE_REPLACE_EXISTING|MOVEFILE_WRITE_THROUGH. os.Rename passes only the
// first flag, so its result may still be in cache when it returns.
func rename(oldpath, newpath string) error {
	from, err := syscall.UTF16PtrFromString(oldpath)
	if err != nil {
		return &os.LinkError{Op: "rename", Old: oldpath, New: newpath, Err: err}
	}
	to, err := syscall.UTF16PtrFromString(newpath)
	if err != nil {
		return &os.LinkError{Op: "rename", Old: oldpath, New: newpath, Err: err}
	}
	r1, _, e := procMoveFileExW.Call(uintptr(unsafe.Pointer(from)), uintptr(unsafe.Pointer(to)), movefileReplaceExisting|movefileWriteThrough)
	if r1 == 0 {
		return &os.LinkError{Op: "rename", Old: oldpath, New: newpath, Err: e}
	}
	return nil
}
