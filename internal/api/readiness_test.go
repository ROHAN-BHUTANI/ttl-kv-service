package api

import (
	"bytes"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/ROHAN-BHUTANI/ttl-kv-service/internal/store"
	"github.com/ROHAN-BHUTANI/ttl-kv-service/internal/wal"
)

func code(t *testing.T, h http.Handler, method, path, body string) int {
	t.Helper()
	return do(t, h, method, path, body).Code
}

// ---------------------------------------------------------------------------
// the starting state
// ---------------------------------------------------------------------------

func TestStartingServerIsAliveButNotReadyAndRefusesKeyRequests(t *testing.T) {
	h := NewStarting().Handler()
	if got := code(t, h, "GET", "/healthz", ""); got != http.StatusOK {
		t.Fatalf("healthz while starting: %d, want 200 (the process is alive)", got)
	}
	if got := code(t, h, "GET", "/readyz", ""); got != http.StatusServiceUnavailable {
		t.Fatalf("readyz while starting: %d, want 503", got)
	}
	for _, tc := range []struct{ method, body string }{{"GET", ""}, {"PUT", "v"}, {"DELETE", ""}} {
		rec := do(t, h, tc.method, "/v1/keys/k", tc.body)
		if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "starting") {
			t.Fatalf("%s while starting: %d %s, want 503 'service is starting'", tc.method, rec.Code, rec.Body.String())
		}
	}
	if got := code(t, h, "GET", "/metrics", ""); got != http.StatusOK {
		t.Fatalf("metrics while starting: %d", got)
	}
}

func TestAttachMakesTheServerReady(t *testing.T) {
	srv := NewStarting()
	h := srv.Handler()
	if got := code(t, h, "GET", "/readyz", ""); got != http.StatusServiceUnavailable {
		t.Fatalf("before Attach: %d", got)
	}
	srv.Attach(store.New())
	if got := code(t, h, "GET", "/readyz", ""); got != http.StatusOK {
		t.Fatalf("after Attach: %d, want 200", got)
	}
	if got := code(t, h, "PUT", "/v1/keys/k", "v"); got != http.StatusNoContent {
		t.Fatalf("put after Attach: %d", got)
	}
}

// SetReady(true) alone must not make an unattached server ready.
func TestSetReadyCannotMakeAServerWithoutAStoreReady(t *testing.T) {
	srv := NewStarting()
	srv.SetReady(true)
	if got := code(t, srv.Handler(), "GET", "/readyz", ""); got != http.StatusServiceUnavailable {
		t.Fatalf("readyz = %d, want 503 without a store", got)
	}
}

func TestDrainingStillTurnsAnAttachedServerNotReady(t *testing.T) {
	srv := New(store.New())
	srv.SetReady(false)
	if got := code(t, srv.Handler(), "GET", "/readyz", ""); got != http.StatusServiceUnavailable {
		t.Fatalf("readyz while draining = %d", got)
	}
}

// ---------------------------------------------------------------------------
// a failed recovery never becomes ready
// ---------------------------------------------------------------------------

// This mirrors what main does: start unready, try to open the store, attach only
// on success.
func TestFailedRecoveryLeavesTheServerNotReady(t *testing.T) {
	dir := t.TempDir()
	log := wal.AppendHeader(nil)
	for _, r := range []wal.Record{{Op: wal.OpSet, Key: "a", Value: []byte("1")}, {Op: wal.OpSet, Key: "b", Value: []byte("2")}, {Op: wal.OpSet, Key: "c", Value: []byte("3")}} {
		var err error
		if log, err = wal.Append(log, r); err != nil {
			t.Fatal(err)
		}
	}
	log[wal.HeaderSize+12] ^= 0x01 // damage the first record: corruption, not a torn tail
	path := filepath.Join(dir, "wal.log")
	if err := os.WriteFile(path, log, 0o644); err != nil {
		t.Fatal(err)
	}

	srv := NewStarting()
	h := srv.Handler()
	st, err := store.Open(store.Options{Dir: dir, Policy: wal.SyncNone})
	var ce *wal.CorruptionError
	if st != nil || !errors.As(err, &ce) {
		t.Fatalf("Open = %v, %v; want a corruption error and no store", st, err)
	}
	// main does not attach on failure: the server must still be unready.
	if got := code(t, h, "GET", "/readyz", ""); got != http.StatusServiceUnavailable {
		t.Fatalf("readyz after a failed recovery = %d, want 503", got)
	}
	if got := code(t, h, "GET", "/v1/keys/a", ""); got != http.StatusServiceUnavailable {
		t.Fatalf("key request after a failed recovery = %d, want 503", got)
	}
	if got, _ := os.ReadFile(path); !bytes.Equal(got, log) {
		t.Fatal("a failed recovery must leave the log untouched")
	}
}

func TestSuccessfulRecoveryBecomesReadyOnlyAfterAttach(t *testing.T) {
	dir := t.TempDir()
	first, err := store.Open(store.Options{Dir: dir, Policy: wal.SyncNone})
	if err != nil {
		t.Fatal(err)
	}
	first.Set("k", []byte("v"), 0)
	first.Close()

	srv := NewStarting()
	h := srv.Handler()
	st, err := store.Open(store.Options{Dir: dir, Policy: wal.SyncNone})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if got := code(t, h, "GET", "/readyz", ""); got != http.StatusServiceUnavailable {
		t.Fatalf("recovered but not attached: readyz = %d, want 503", got)
	}
	srv.Attach(st)
	if got := code(t, h, "GET", "/readyz", ""); got != http.StatusOK {
		t.Fatalf("readyz after Attach = %d", got)
	}
	if rec := do(t, h, "GET", "/v1/keys/k", ""); rec.Code != http.StatusOK || rec.Body.String() != "v" {
		t.Fatalf("recovered value: %d %q", rec.Code, rec.Body.String())
	}
}

// ---------------------------------------------------------------------------
// a permanent log failure turns readiness off; reads continue; writes stay refused
// ---------------------------------------------------------------------------

type toggleFile struct {
	mu        sync.Mutex
	failWrite bool
}

func (f *toggleFile) Write(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failWrite {
		return 0, errors.New("disk full")
	}
	return len(p), nil
}
func (f *toggleFile) Sync() error  { return nil }
func (f *toggleFile) Close() error { return nil }
func (f *toggleFile) set(v bool) {
	f.mu.Lock()
	f.failWrite = v
	f.mu.Unlock()
}

func TestReadinessTurnsOffAfterAPermanentLogFailure(t *testing.T) {
	f := &toggleFile{}
	w, err := wal.NewWriter(f, wal.Options{Policy: wal.SyncAlways})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	h := New(store.NewWithLog(w)).Handler()

	if got := code(t, h, "GET", "/readyz", ""); got != http.StatusOK {
		t.Fatalf("healthy: readyz = %d", got)
	}
	if got := code(t, h, "PUT", "/v1/keys/before", "v"); got != http.StatusNoContent {
		t.Fatalf("healthy put: %d", got)
	}

	f.set(true)
	if got := code(t, h, "PUT", "/v1/keys/after", "v"); got != http.StatusInternalServerError {
		t.Fatalf("put with a failing disk: %d, want 500", got)
	}
	if got := code(t, h, "GET", "/readyz", ""); got != http.StatusServiceUnavailable {
		t.Fatalf("readyz after a write failure = %d, want 503", got)
	}
	if rec := do(t, h, "GET", "/v1/keys/before", ""); rec.Code != http.StatusOK || rec.Body.String() != "v" {
		t.Fatalf("reads must continue: %d %q", rec.Code, rec.Body.String())
	}
	if got := code(t, h, "GET", "/healthz", ""); got != http.StatusOK {
		t.Fatalf("liveness must stay up: %d", got)
	}

	f.set(false) // the disk comes back, but the writer is permanently failed
	if got := code(t, h, "PUT", "/v1/keys/again", "v"); got != http.StatusInternalServerError {
		t.Fatalf("put after the disk recovered: %d, want 500 (writes stay rejected)", got)
	}
	if got := code(t, h, "DELETE", "/v1/keys/before", ""); got != http.StatusInternalServerError {
		t.Fatalf("delete after the failure: %d, want 500", got)
	}
	if got := code(t, h, "GET", "/readyz", ""); got != http.StatusServiceUnavailable {
		t.Fatalf("readyz must stay 503: %d", got)
	}
}
