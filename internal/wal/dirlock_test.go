package wal

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// single-process behaviour
// ---------------------------------------------------------------------------

func TestLockDirIsExclusive(t *testing.T) {
	dir := t.TempDir()
	first, err := LockDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	second, err := LockDir(dir)
	if second != nil || !errors.Is(err, ErrLocked) {
		t.Fatalf("second LockDir = %v, %v; want nil and ErrLocked", second, err)
	}
	if !strings.Contains(err.Error(), filepath.Join(dir, LockFileName)) {
		t.Fatalf("error %q should name the lock file", err)
	}
	if err := first.Unlock(); err != nil {
		t.Fatal(err)
	}
	third, err := LockDir(dir)
	if err != nil {
		t.Fatalf("LockDir after Unlock = %v", err)
	}
	third.Unlock()
}

func TestUnlockIsIdempotent(t *testing.T) {
	l, err := LockDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := l.Unlock(); err != nil {
			t.Fatalf("Unlock #%d = %v", i+1, err)
		}
	}
}

func TestLockDirDifferentDirectoriesDoNotConflict(t *testing.T) {
	a, err := LockDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer a.Unlock()
	b, err := LockDir(t.TempDir())
	if err != nil {
		t.Fatalf("independent directories must not conflict: %v", err)
	}
	b.Unlock()
}

func TestLockDirMissingDirectoryIsAnErrorNotALock(t *testing.T) {
	l, err := LockDir(filepath.Join(t.TempDir(), "does-not-exist"))
	if l != nil || err == nil || errors.Is(err, ErrLocked) {
		t.Fatalf("got %v, %v; want a plain file error", l, err)
	}
}

// If the platform cannot lock, LockDir must fail and leave nothing open.
func TestLockDirFailsClosedWhenLockingIsUnsupported(t *testing.T) {
	old := lockFile
	defer func() { lockFile = old }()
	lockFile = func(*os.File) error { return ErrLockUnsupported }

	l, err := LockDir(t.TempDir())
	if l != nil || !errors.Is(err, ErrLockUnsupported) {
		t.Fatalf("got %v, %v; want nil and ErrLockUnsupported", l, err)
	}
}

func TestLockDirReportsOtherLockErrorsAndReleasesTheFile(t *testing.T) {
	old := lockFile
	defer func() { lockFile = old }()
	boom := errors.New("lock exploded")
	lockFile = func(*os.File) error { return boom }

	dir := t.TempDir()
	if l, err := LockDir(dir); l != nil || !errors.Is(err, boom) || errors.Is(err, ErrLocked) {
		t.Fatalf("got %v, %v", l, err)
	}
	lockFile = old // the failed attempt must not have left the file locked or open
	l, err := LockDir(dir)
	if err != nil {
		t.Fatalf("LockDir after a failed attempt = %v", err)
	}
	l.Unlock()
}

func TestUnlockReportsPlatformErrorButStillClosesTheFile(t *testing.T) {
	oldUnlock := unlockFile
	defer func() { unlockFile = oldUnlock }()
	boom := errors.New("unlock exploded")
	unlockFile = func(*os.File) error { return boom }

	l, err := LockDir(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Unlock(); !errors.Is(err, boom) {
		t.Fatalf("Unlock = %v, want the platform error", err)
	}
	if err := l.Unlock(); err != nil {
		t.Fatalf("a repeated Unlock must be a no-op, got %v", err)
	}
}

func TestSyncDir(t *testing.T) {
	dir := t.TempDir()
	if err := SyncDir(dir); err != nil {
		t.Fatalf("SyncDir(existing) = %v", err)
	}
	if err := SyncDir(filepath.Join(dir, "missing")); err == nil {
		t.Fatal("SyncDir of a missing directory must fail")
	}
	file := filepath.Join(dir, "a-file")
	if err := os.WriteFile(file, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS == "windows" { // the Windows variant checks it is a directory
		if err := SyncDir(file); err == nil {
			t.Fatal("SyncDir of a regular file must fail")
		}
	}
}

// ---------------------------------------------------------------------------
// real, separate processes
//
// The test binary re-executes itself as a helper that takes the lock. It talks
// to the parent over stdin/stdout, so there is no timing involved except the
// bounded waits for the helper to say something.
// ---------------------------------------------------------------------------

const (
	helperDirEnv  = "WAL_LOCK_HELPER_DIR"
	helperModeEnv = "WAL_LOCK_HELPER_MODE"
)

// TestHelperLockProcess is not a test: when the environment asks for it, it runs
// as the helper process and exits.
//
//	mode hold: take the lock, print LOCKED, then act on a command read from stdin:
//	           "release" unlocks and prints RELEASED; "exit" exits holding the lock.
//	mode try:  try the lock once; print LOCKED or BUSY and exit.
func TestHelperLockProcess(t *testing.T) {
	dir := os.Getenv(helperDirEnv)
	if dir == "" {
		t.Skip("helper process only")
	}
	l, err := LockDir(dir)
	if errors.Is(err, ErrLocked) {
		fmt.Println("BUSY")
		os.Exit(4)
	}
	if err != nil {
		fmt.Println("ERROR", err)
		os.Exit(3)
	}
	fmt.Println("LOCKED")
	if os.Getenv(helperModeEnv) == "try" {
		os.Exit(0)
	}
	cmd, _ := bufio.NewReader(os.Stdin).ReadString('\n')
	if strings.TrimSpace(cmd) == "release" {
		l.Unlock()
		fmt.Println("RELEASED")
	}
	os.Exit(0) // "exit": leave while still holding the lock
}

type helper struct {
	t     *testing.T
	cmd   *exec.Cmd
	stdin io.WriteCloser
	lines chan string
}

func startHelper(t *testing.T, dir, mode string) *helper {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestHelperLockProcess$")
	cmd.Env = append(os.Environ(), helperDirEnv+"="+dir, helperModeEnv+"="+mode)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	h := &helper{t: t, cmd: cmd, stdin: stdin, lines: make(chan string, 16)}
	go func() {
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			h.lines <- strings.TrimSpace(sc.Text())
		}
		close(h.lines)
	}()
	t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
	return h
}

// expect waits (failure path only: 20 s) for the helper to print want.
func (h *helper) expect(want string) {
	h.t.Helper()
	deadline := time.After(20 * time.Second)
	for {
		select {
		case line, ok := <-h.lines:
			if !ok {
				h.t.Fatalf("helper exited before printing %q", want)
			}
			if line == want {
				return
			}
			if strings.HasPrefix(line, "ERROR") || line == "BUSY" {
				h.t.Fatalf("helper said %q while waiting for %q", line, want)
			}
		case <-deadline:
			h.t.Fatalf("timed out waiting for helper to print %q", want)
		}
	}
}

func (h *helper) send(cmd string) {
	h.t.Helper()
	if _, err := io.WriteString(h.stdin, cmd+"\n"); err != nil {
		h.t.Fatal(err)
	}
}

func (h *helper) wait() error { return h.cmd.Wait() }

// lockEventually retries while the operating system finishes cleaning up a
// terminated process; it never retries an ordinary ErrLocked from a live holder
// for longer than the deadline.
func lockEventually(t *testing.T, dir string) *DirLock {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		l, err := LockDir(dir)
		if err == nil {
			return l
		}
		if !errors.Is(err, ErrLocked) || time.Now().After(deadline) {
			t.Fatalf("could not take the lock after the other process ended: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestSecondProcessCannotTakeTheLock(t *testing.T) {
	dir := t.TempDir()
	holder := startHelper(t, dir, "hold")
	holder.expect("LOCKED")

	// This process is blocked...
	if l, err := LockDir(dir); l != nil || !errors.Is(err, ErrLocked) {
		t.Fatalf("while another process holds the lock: %v, %v; want ErrLocked", l, err)
	}
	// ...and so is a third process.
	other := startHelper(t, dir, "try")
	deadline := time.After(20 * time.Second)
	select {
	case line := <-other.lines:
		if line != "BUSY" {
			t.Fatalf("second helper printed %q, want BUSY", line)
		}
	case <-deadline:
		t.Fatal("timed out waiting for the second helper")
	}
	if err := other.wait(); err == nil {
		t.Fatal("the second helper should have exited with a failure status")
	}

	holder.send("release")
	holder.expect("RELEASED")
	if err := holder.wait(); err != nil {
		t.Fatalf("holder: %v", err)
	}
}

func TestLockIsReleasedWhenTheHolderUnlocksAndExitsNormally(t *testing.T) {
	dir := t.TempDir()
	holder := startHelper(t, dir, "hold")
	holder.expect("LOCKED")
	holder.send("release")
	holder.expect("RELEASED")
	if err := holder.wait(); err != nil {
		t.Fatalf("holder: %v", err)
	}
	lockEventually(t, dir).Unlock()
}

func TestLockIsReleasedWhenTheHolderExitsWithoutUnlocking(t *testing.T) {
	dir := t.TempDir()
	holder := startHelper(t, dir, "hold")
	holder.expect("LOCKED")
	holder.send("exit")
	if err := holder.wait(); err != nil {
		t.Fatalf("holder: %v", err)
	}
	lockEventually(t, dir).Unlock()
}

// The important one for crash recovery: a killed process must not leave a lock
// behind that blocks the restart.
func TestLockIsReleasedWhenTheHolderIsKilled(t *testing.T) {
	dir := t.TempDir()
	holder := startHelper(t, dir, "hold")
	holder.expect("LOCKED")
	if l, err := LockDir(dir); l != nil || !errors.Is(err, ErrLocked) {
		t.Fatalf("holder is alive but the lock was available: %v, %v", l, err)
	}
	if err := holder.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	holder.wait() // returns the kill status; only the termination matters
	lockEventually(t, dir).Unlock()
}
