package wal

// Rename atomically replaces newpath with oldpath. Unlike os.Rename on Windows,
// it asks the system not to return until the move has reached the disk
// (MOVEFILE_WRITE_THROUGH), because Windows has no directory fsync to follow it
// with: on Unix this is os.Rename and the caller follows it with SyncDir.
func Rename(oldpath, newpath string) error { return rename(oldpath, newpath) }
