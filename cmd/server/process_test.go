package main

// Real-process tests: the server binary is built and run as a separate OS
// process, killed without warning, and restarted on the same data directory.
// They are skipped with -short because they build the binary.

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/ROHAN-BHUTANI/ttl-kv-service/internal/wal"
)

var (
	binDir    string
	buildOnce sync.Once
	binPath   string
	buildErr  error
)

func TestMain(m *testing.M) {
	code := m.Run()
	if binDir != "" {
		os.RemoveAll(binDir)
	}
	os.Exit(code)
}

func serverBinary(t *testing.T) string {
	t.Helper()
	if testing.Short() {
		t.Skip("builds and runs the server binary")
	}
	buildOnce.Do(func() {
		dir, err := os.MkdirTemp("", "ttlkv-bin-")
		if err != nil {
			buildErr = err
			return
		}
		binDir = dir
		name := "server"
		if runtime.GOOS == "windows" {
			name += ".exe"
		}
		binPath = filepath.Join(dir, name)
		if out, err := exec.Command("go", "build", "-o", binPath, ".").CombinedOutput(); err != nil {
			buildErr = fmt.Errorf("go build: %v\n%s", err, out)
		}
	})
	if buildErr != nil {
		t.Fatal(buildErr)
	}
	return binPath
}

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

type server struct {
	t      *testing.T
	cmd    *exec.Cmd
	addr   string
	out    *syncBuf
	exited chan struct{}
	err    error // valid after exited is closed
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func startServer(t *testing.T, env ...string) *server {
	t.Helper()
	bin := serverBinary(t)
	addr := freeAddr(t)
	cmd := exec.Command(bin)
	cmd.Env = append(os.Environ(), append([]string{"ADDR=" + addr}, env...)...)
	out := &syncBuf{}
	cmd.Stdout, cmd.Stderr = out, out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	s := &server{t: t, cmd: cmd, addr: addr, out: out, exited: make(chan struct{})}
	go func() { s.err = cmd.Wait(); close(s.exited) }()
	t.Cleanup(func() {
		cmd.Process.Kill()
		select {
		case <-s.exited:
		case <-time.After(10 * time.Second):
		}
	})
	return s
}

var client = &http.Client{Timeout: 3 * time.Second}

func (s *server) do(method, path, body string) (int, string, error) {
	req, err := http.NewRequest(method, "http://"+s.addr+path, strings.NewReader(body))
	if err != nil {
		return 0, "", err
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b), nil
}

func (s *server) mustDo(method, path, body string) (int, string) {
	s.t.Helper()
	code, b, err := s.do(method, path, body)
	if err != nil {
		s.t.Fatalf("%s %s: %v\nserver output:\n%s", method, path, err, s.out.String())
	}
	return code, b
}

// waitReady polls /readyz until 200. It fails if the process exits first.
func (s *server) waitReady() {
	s.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case <-s.exited:
			s.t.Fatalf("the server exited before becoming ready: %v\n%s", s.err, s.out.String())
		default:
		}
		if code, _, err := s.do("GET", "/readyz", ""); err == nil && code == http.StatusOK {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	s.t.Fatalf("the server did not become ready\n%s", s.out.String())
}

// kill terminates the process abruptly (SIGKILL / TerminateProcess): no
// shutdown code runs, which is what a crash looks like.
func (s *server) kill() {
	s.t.Helper()
	if err := s.cmd.Process.Kill(); err != nil {
		s.t.Fatal(err)
	}
	select {
	case <-s.exited:
	case <-time.After(15 * time.Second):
		s.t.Fatal("the killed server did not exit")
	}
}

// neverReadyUntilExit polls /readyz until the process exits and fails if it ever
// answers 200. It returns the exit code.
func (s *server) neverReadyUntilExit() int {
	s.t.Helper()
	deadline := time.After(30 * time.Second)
	for {
		select {
		case <-s.exited:
			var ee *exec.ExitError
			if errors.As(s.err, &ee) {
				return ee.ExitCode()
			}
			if s.err == nil {
				return 0
			}
			s.t.Fatalf("unexpected wait error: %v", s.err)
		case <-deadline:
			s.t.Fatalf("the server did not exit\n%s", s.out.String())
		default:
		}
		if code, _, err := s.do("GET", "/readyz", ""); err == nil && code == http.StatusOK {
			s.t.Fatalf("the server reported ready although recovery could not succeed\n%s", s.out.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func dataEnv(dir string, extra ...string) []string {
	return append([]string{"DATA_DIR=" + dir, "FSYNC_POLICY=always"}, extra...)
}

func buildLog(t *testing.T, recs ...wal.Record) []byte {
	t.Helper()
	data := wal.AppendHeader(nil)
	for _, r := range recs {
		var err error
		if data, err = wal.Append(data, r); err != nil {
			t.Fatal(err)
		}
	}
	return data
}

// ---------------------------------------------------------------------------

// Acknowledged writes under fsync=always survive an abrupt kill.
func TestAcknowledgedWritesSurviveKillingTheProcess(t *testing.T) {
	dir := t.TempDir()
	s1 := startServer(t, dataEnv(dir)...)
	s1.waitReady()

	want := map[string]string{}
	for i := 0; i < 100; i++ {
		k, v := fmt.Sprintf("key-%03d", i), fmt.Sprintf("value-%03d", i)
		path := "/v1/keys/" + k
		if i%3 == 0 {
			path += "?ttl=3600"
		}
		if code, _ := s1.mustDo("PUT", path, v); code != http.StatusNoContent {
			t.Fatalf("PUT %s: %d", k, code)
		}
		want[k] = v
	}
	for i := 0; i < 100; i += 10 { // overwrite
		k := fmt.Sprintf("key-%03d", i)
		if code, _ := s1.mustDo("PUT", "/v1/keys/"+k, "rewritten"); code != http.StatusNoContent {
			t.Fatalf("overwrite %s: %d", k, code)
		}
		want[k] = "rewritten"
	}
	for i := 5; i < 100; i += 10 { // delete
		k := fmt.Sprintf("key-%03d", i)
		if code, _ := s1.mustDo("DELETE", "/v1/keys/"+k, ""); code != http.StatusNoContent {
			t.Fatalf("delete %s: %d", k, code)
		}
		delete(want, k)
	}

	s1.kill()

	s2 := startServer(t, dataEnv(dir)...)
	s2.waitReady()
	for i := 0; i < 100; i++ {
		k := fmt.Sprintf("key-%03d", i)
		code, body := s2.mustDo("GET", "/v1/keys/"+k, "")
		if v, ok := want[k]; ok {
			if code != http.StatusOK || body != v {
				t.Fatalf("after the crash %s = %d %q, want %q", k, code, body, v)
			}
		} else if code != http.StatusNotFound {
			t.Fatalf("after the crash the deleted key %s = %d, want 404", k, code)
		}
	}
	if !strings.Contains(s2.out.String(), "recovery complete") {
		t.Fatalf("expected a recovery log line:\n%s", s2.out.String())
	}
}

// A crash in the middle of an append leaves a partial record: the server removes
// it, keeps everything before it, and says so.
func TestServerRemovesATornTailAndKeepsEarlierWrites(t *testing.T) {
	dir := t.TempDir()
	s1 := startServer(t, dataEnv(dir)...)
	s1.waitReady()
	for _, k := range []string{"a", "b", "c"} {
		if code, _ := s1.mustDo("PUT", "/v1/keys/"+k, "v-"+k); code != http.StatusNoContent {
			t.Fatalf("PUT %s: %d", k, code)
		}
	}
	s1.kill()

	path := filepath.Join(dir, "wal.log")
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	torn := buildLog(t, wal.Record{Op: wal.OpSet, Key: "d", Value: []byte("never acknowledged")})[wal.HeaderSize:]
	if _, err := f.Write(torn[:len(torn)-5]); err != nil { // the append was interrupted
		t.Fatal(err)
	}
	f.Close()

	s2 := startServer(t, dataEnv(dir)...)
	s2.waitReady()
	for _, k := range []string{"a", "b", "c"} {
		if code, body := s2.mustDo("GET", "/v1/keys/"+k, ""); code != http.StatusOK || body != "v-"+k {
			t.Fatalf("%s = %d %q", k, code, body)
		}
	}
	if code, _ := s2.mustDo("GET", "/v1/keys/d", ""); code != http.StatusNotFound {
		t.Fatalf("the interrupted write must not appear, got %d", code)
	}
	if !strings.Contains(s2.out.String(), "removed an incomplete final write") {
		t.Fatalf("the repair must be logged:\n%s", s2.out.String())
	}
}

// Corruption stops startup. The service never reports ready, exits non-zero,
// names the byte offset, and leaves the log untouched.
func TestServerRefusesACorruptLogAndNeverBecomesReady(t *testing.T) {
	dir := t.TempDir()
	data := buildLog(t,
		wal.Record{Op: wal.OpSet, Key: "a", Value: []byte("1")},
		wal.Record{Op: wal.OpSet, Key: "b", Value: []byte("2")},
		wal.Record{Op: wal.OpSet, Key: "c", Value: []byte("3")})
	data[wal.HeaderSize+10] ^= 0x04 // damage the first record
	path := filepath.Join(dir, "wal.log")
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}

	s := startServer(t, dataEnv(dir)...)
	if code := s.neverReadyUntilExit(); code != exitFailure {
		t.Fatalf("exit code = %d, want %d\n%s", code, exitFailure, s.out.String())
	}
	out := s.out.String()
	if !strings.Contains(out, "recovery failed") || !strings.Contains(out, fmt.Sprintf("byte offset %d", wal.HeaderSize)) {
		t.Fatalf("the failure must be reported with the byte offset:\n%s", out)
	}
	if got, _ := os.ReadFile(path); !bytes.Equal(got, data) {
		t.Fatal("the log was modified although recovery failed")
	}
}

func TestServerRefusesADirectoryOwnedByAnotherProcess(t *testing.T) {
	dir := t.TempDir()
	owner, err := wal.LockDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Unlock()

	s := startServer(t, dataEnv(dir)...)
	if code := s.neverReadyUntilExit(); code != exitFailure {
		t.Fatalf("exit code = %d, want %d\n%s", code, exitFailure, s.out.String())
	}
	if !strings.Contains(s.out.String(), "locked") {
		t.Fatalf("expected the lock failure to be reported:\n%s", s.out.String())
	}
}

func TestServerRejectsInvalidPersistenceConfiguration(t *testing.T) {
	s := startServer(t, "DATA_DIR="+t.TempDir(), "FSYNC_POLICY=sometimes")
	if code := s.neverReadyUntilExit(); code != exitConfig {
		t.Fatalf("exit code = %d, want %d\n%s", code, exitConfig, s.out.String())
	}
	if !strings.Contains(s.out.String(), "invalid persistence configuration") {
		t.Fatalf("output:\n%s", s.out.String())
	}
}

// Without DATA_DIR nothing changes: ready immediately, data lost on restart.
func TestInMemoryModeIsUnchanged(t *testing.T) {
	s1 := startServer(t)
	s1.waitReady()
	if code, _ := s1.mustDo("PUT", "/v1/keys/k", "v"); code != http.StatusNoContent {
		t.Fatalf("PUT: %d", code)
	}
	if code, body := s1.mustDo("GET", "/v1/keys/k", ""); code != http.StatusOK || body != "v" {
		t.Fatalf("GET: %d %q", code, body)
	}
	s1.kill()
	s2 := startServer(t)
	s2.waitReady()
	if code, _ := s2.mustDo("GET", "/v1/keys/k", ""); code != http.StatusNotFound {
		t.Fatalf("an in-memory server must start empty, got %d", code)
	}
	if strings.Contains(s2.out.String(), "recovering") {
		t.Fatal("recovery must not run without DATA_DIR")
	}
}

// Graceful shutdown on SIGTERM closes the log and exits 0 (not possible to
// deliver to a child process on Windows, so this runs only on Unix).
func TestSIGTERMShutsDownCleanlyAndKeepsTheData(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("cannot send SIGTERM to a child process on Windows")
	}
	dir := t.TempDir()
	s1 := startServer(t, dataEnv(dir)...)
	s1.waitReady()
	if code, _ := s1.mustDo("PUT", "/v1/keys/k", "v"); code != http.StatusNoContent {
		t.Fatalf("PUT: %d", code)
	}
	if err := s1.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case <-s1.exited:
	case <-time.After(30 * time.Second):
		t.Fatalf("did not exit after SIGTERM\n%s", s1.out.String())
	}
	if s1.err != nil {
		t.Fatalf("exit status after SIGTERM: %v\n%s", s1.err, s1.out.String())
	}
	s2 := startServer(t, dataEnv(dir)...)
	s2.waitReady()
	if code, body := s2.mustDo("GET", "/v1/keys/k", ""); code != http.StatusOK || body != "v" {
		t.Fatalf("GET after restart: %d %q", code, body)
	}
}
