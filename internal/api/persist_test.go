package api

import (
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/ROHAN-BHUTANI/ttl-kv-service/internal/store"
	"github.com/ROHAN-BHUTANI/ttl-kv-service/internal/wal"
)

// apiLog records appended records and can be told to fail. Like the real
// writer it refuses records the codec cannot encode.
type apiLog struct {
	mu   sync.Mutex
	recs []wal.Record
	fail error
}

func (l *apiLog) Append(r wal.Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.fail != nil {
		return l.fail
	}
	if _, err := wal.Append(nil, r); err != nil {
		return err
	}
	l.recs = append(l.recs, wal.Record{Op: r.Op, Key: r.Key, ExpiresAt: r.ExpiresAt, Value: append([]byte(nil), r.Value...)})
	return nil
}

func (l *apiLog) setFail(err error) {
	l.mu.Lock()
	l.fail = err
	l.mu.Unlock()
}

func (l *apiLog) count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.recs)
}

func TestPersistentPutAndDeleteAreLoggedAndAcknowledged(t *testing.T) {
	l := &apiLog{}
	h := New(store.NewWithLog(l)).Handler()

	if rec := do(t, h, "PUT", "/v1/keys/k?ttl=60", "hello"); rec.Code != http.StatusNoContent {
		t.Fatalf("put: %d", rec.Code)
	}
	if rec := do(t, h, "GET", "/v1/keys/k", ""); rec.Code != http.StatusOK || rec.Body.String() != "hello" {
		t.Fatalf("get: %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(t, h, "DELETE", "/v1/keys/k", ""); rec.Code != http.StatusNoContent {
		t.Fatalf("delete: %d", rec.Code)
	}
	if rec := do(t, h, "DELETE", "/v1/keys/k", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("delete of a missing key: %d, want 404", rec.Code)
	}
	if rec := do(t, h, "GET", "/v1/keys/k", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("get after delete: %d", rec.Code)
	}
	if got := l.count(); got != 2 {
		t.Fatalf("log holds %d records, want 2 (one set, one delete; the 404 delete logs nothing)", got)
	}
}

// A write that could not be logged must be reported as a failure, not as success,
// and must not be visible afterwards.
func TestPersistentPutFailureIsReportedAndNotApplied(t *testing.T) {
	l := &apiLog{}
	h := New(store.NewWithLog(l)).Handler()
	l.setFail(errors.New("disk on fire"))

	rec := do(t, h, "PUT", "/v1/keys/new", "v")
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("put with a failing log: %d, want 500", rec.Code)
	}
	if body := rec.Body.String(); !strings.Contains(body, "storage failure") || strings.Contains(body, "disk on fire") {
		t.Fatalf("error body %s should say storage failure without leaking the internal cause", body)
	}
	if rec := do(t, h, "GET", "/v1/keys/new", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("a failed put must not be visible, get gave %d", rec.Code)
	}
}

func TestPersistentOverwriteAndDeleteFailuresLeaveTheOldValue(t *testing.T) {
	l := &apiLog{}
	h := New(store.NewWithLog(l)).Handler()
	if rec := do(t, h, "PUT", "/v1/keys/k", "original"); rec.Code != http.StatusNoContent {
		t.Fatalf("setup put: %d", rec.Code)
	}
	l.setFail(errors.New("disk on fire"))

	if rec := do(t, h, "PUT", "/v1/keys/k", "overwrite"); rec.Code != http.StatusInternalServerError {
		t.Fatalf("overwrite with a failing log: %d, want 500", rec.Code)
	}
	if rec := do(t, h, "GET", "/v1/keys/k", ""); rec.Body.String() != "original" {
		t.Fatalf("value after a failed overwrite = %q, want the original", rec.Body.String())
	}
	if rec := do(t, h, "DELETE", "/v1/keys/k", ""); rec.Code != http.StatusInternalServerError {
		t.Fatalf("delete with a failing log: %d, want 500", rec.Code)
	}
	if rec := do(t, h, "GET", "/v1/keys/k", ""); rec.Code != http.StatusOK || rec.Body.String() != "original" {
		t.Fatalf("a failed delete must leave the key: get gave %d %q", rec.Code, rec.Body.String())
	}
}

// KNOWN MISMATCH, decision pending: the log can store keys up to 64 KiB but the
// API does not limit key length. With persistence enabled such a key is refused
// by the log and surfaces as a generic 500. This test records the current
// behaviour so a deliberate change (for example a 400 with a clear message, or a
// key limit that applies in every mode) shows up as a test change.
func TestOverlongKeyWithPersistenceCurrentlyReturns500(t *testing.T) {
	l := &apiLog{}
	h := New(store.NewWithLog(l)).Handler()
	longKey := strings.Repeat("k", wal.MaxKeyBytes+1)

	if rec := do(t, h, "PUT", "/v1/keys/"+longKey, "v"); rec.Code != http.StatusInternalServerError {
		t.Fatalf("over-long key with persistence: %d, want the current 500", rec.Code)
	}
	if rec := do(t, h, "GET", "/v1/keys/"+longKey, ""); rec.Code != http.StatusNotFound {
		t.Fatalf("a refused key must not be stored, get gave %d", rec.Code)
	}
	// Without persistence the same key is accepted (existing behaviour, unchanged).
	plain := New(store.New()).Handler()
	if rec := do(t, plain, "PUT", "/v1/keys/"+longKey, "v"); rec.Code != http.StatusNoContent {
		t.Fatalf("over-long key without persistence: %d, want 204", rec.Code)
	}
}
