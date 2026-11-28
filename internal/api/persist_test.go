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

// The key limit is the log's and applies in every mode: a key over
// wal.MaxKeyBytes is a client error (400), and the boundary is accepted.
func TestKeyLimitBoundaryAndErrorMapping(t *testing.T) {
	l := &apiLog{}
	h := New(store.NewWithLog(l)).Handler()
	exact := strings.Repeat("k", wal.MaxKeyBytes)
	over := strings.Repeat("k", wal.MaxKeyBytes+1)

	if rec := do(t, h, "PUT", "/v1/keys/"+exact, "v"); rec.Code != http.StatusNoContent {
		t.Fatalf("key of exactly %d bytes: %d, want 204", wal.MaxKeyBytes, rec.Code)
	}
	if rec := do(t, h, "GET", "/v1/keys/"+exact, ""); rec.Code != http.StatusOK || rec.Body.String() != "v" {
		t.Fatalf("the boundary key must be readable: %d %q", rec.Code, rec.Body.String())
	}
	rec := do(t, h, "PUT", "/v1/keys/"+over, "v")
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "key too long") || !strings.Contains(rec.Body.String(), "65536") {
		t.Fatalf("key of %d bytes: %d %s, want 400 with a clear message", wal.MaxKeyBytes+1, rec.Code, rec.Body.String())
	}
	if rec := do(t, h, "GET", "/v1/keys/"+over, ""); rec.Code != http.StatusNotFound {
		t.Fatalf("a refused key must not exist: GET gave %d", rec.Code)
	}
	if rec := do(t, h, "DELETE", "/v1/keys/"+over, ""); rec.Code != http.StatusNotFound {
		t.Fatalf("DELETE of a key that cannot exist: %d, want 404 (never 500)", rec.Code)
	}
	if n := len(l.recs); n != 1 {
		t.Fatalf("the log holds %d records, want only the boundary key's", n)
	}
	// The same check precedes reading the body, and a refused key is not a failed log.
	if rec := do(t, h, "PUT", "/v1/keys/"+over+"?ttl=zzz", "v"); rec.Code != http.StatusBadRequest {
		t.Fatalf("%d", rec.Code)
	}
	if rec := do(t, h, "PUT", "/v1/keys/ok", "v"); rec.Code != http.StatusNoContent {
		t.Fatalf("a refused key must not break later writes: %d", rec.Code)
	}
}

// Without persistence the same limit applies (a deliberate compatibility change:
// keys of 64 KiB to about 1 MiB used to be accepted in memory mode).
func TestKeyLimitAppliesWithoutPersistenceToo(t *testing.T) {
	h := New(store.New()).Handler()
	exact := strings.Repeat("k", wal.MaxKeyBytes)
	over := strings.Repeat("k", wal.MaxKeyBytes+1)
	if rec := do(t, h, "PUT", "/v1/keys/"+exact, "v"); rec.Code != http.StatusNoContent {
		t.Fatalf("exact-limit key in memory mode: %d, want 204", rec.Code)
	}
	if rec := do(t, h, "GET", "/v1/keys/"+exact, ""); rec.Code != http.StatusOK || rec.Body.String() != "v" {
		t.Fatalf("exact-limit key must be readable: %d", rec.Code)
	}
	rec := do(t, h, "PUT", "/v1/keys/"+over, "v")
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "key too long") {
		t.Fatalf("over-long key in memory mode: %d %s, want 400", rec.Code, rec.Body.String())
	}
	if rec := do(t, h, "GET", "/v1/keys/"+over, ""); rec.Code != http.StatusNotFound {
		t.Fatalf("GET of a refused key: %d, want 404", rec.Code)
	}
	if rec := do(t, h, "DELETE", "/v1/keys/"+over, ""); rec.Code != http.StatusNotFound {
		t.Fatalf("DELETE of a refused key: %d, want 404", rec.Code)
	}
}

// The value limits of the API and of the log must be the same number, in both
// modes, and over-size values are 413, never 500.
func TestValueLimitMatchesTheLogAndIsNotAServerError(t *testing.T) {
	if maxValueBytes != wal.MaxValueBytes {
		t.Fatalf("API value limit %d != log value limit %d", maxValueBytes, wal.MaxValueBytes)
	}
	for name, st := range map[string]*store.Store{"persistent": store.NewWithLog(&apiLog{}), "memory": store.New()} {
		h := New(st).Handler()
		if rec := do(t, h, "PUT", "/v1/keys/exact", strings.Repeat("v", maxValueBytes)); rec.Code != http.StatusNoContent {
			t.Fatalf("%s: value of exactly the limit: %d, want 204", name, rec.Code)
		}
		if rec := do(t, h, "PUT", "/v1/keys/over", strings.Repeat("v", maxValueBytes+1)); rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("%s: value one byte over: %d, want 413", name, rec.Code)
		}
	}
}

// The limit the API enforces is the store's, which is the log's, in both modes.
func TestMaxKeyBytesIsTheLogsLimit(t *testing.T) {
	if store.MaxKeyBytes != wal.MaxKeyBytes {
		t.Fatalf("store limit %d != log limit %d", store.MaxKeyBytes, wal.MaxKeyBytes)
	}
	for name, st := range map[string]*store.Store{"persistent": store.NewWithLog(&apiLog{}), "memory": store.New()} {
		if err := st.Set(strings.Repeat("k", wal.MaxKeyBytes+1), nil, 0); !errors.Is(err, store.ErrKeyTooLarge) {
			t.Fatalf("%s: Set = %v, want ErrKeyTooLarge", name, err)
		}
		if err := st.Set(strings.Repeat("k", wal.MaxKeyBytes), nil, 0); err != nil {
			t.Fatalf("%s: a key of exactly the limit: %v", name, err)
		}
	}
}
