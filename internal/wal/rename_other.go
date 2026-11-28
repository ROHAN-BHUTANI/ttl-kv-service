//go:build !windows

package wal

import "os"

func rename(oldpath, newpath string) error { return os.Rename(oldpath, newpath) }
