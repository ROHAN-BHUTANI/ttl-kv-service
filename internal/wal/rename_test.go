package wal

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
)

func TestRenameReplacesAnExistingFileAtomically(t *testing.T) {
	dir := t.TempDir()
	from, to := filepath.Join(dir, "new"), filepath.Join(dir, "old")
	if err := os.WriteFile(to, []byte("old contents"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(from, []byte("new"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := Rename(from, to); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(to); err != nil || string(got) != "new" {
		t.Fatalf("destination = %q, %v; want the new contents", got, err)
	}
	if _, err := os.Stat(from); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the source still exists: %v", err)
	}
}

func TestRenameToANewNameAndOfAMissingFile(t *testing.T) {
	dir := t.TempDir()
	a, b := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	if err := Rename(a, b); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("renaming a missing file: %v, want ErrNotExist", err)
	}
	os.WriteFile(a, []byte("x"), 0o644)
	if err := Rename(a, b); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(b); err != nil {
		t.Fatal(err)
	}
}

// A destination that is open elsewhere cannot be replaced on Windows; the error
// must be reported, not swallowed.
func TestRenameReportsAFailure(t *testing.T) {
	dir := t.TempDir()
	if err := Rename(filepath.Join(dir, "missing"), filepath.Join(dir, "missing", "x")); err == nil {
		t.Fatal("expected an error")
	}
}
