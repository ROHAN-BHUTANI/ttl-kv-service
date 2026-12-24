package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ROHAN-BHUTANI/ttl-kv-service/internal/store"
)

func do(t *testing.T, h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestPutGetDelete(t *testing.T) {
	h := New(store.New()).Handler()

	if rec := do(t, h, "PUT", "/v1/keys/greeting", "hello"); rec.Code != http.StatusNoContent {
		t.Fatalf("put: %d", rec.Code)
	}
	rec := do(t, h, "GET", "/v1/keys/greeting", "")
	if rec.Code != http.StatusOK || rec.Body.String() != "hello" {
		t.Fatalf("get: %d %q", rec.Code, rec.Body.String())
	}
	if rec := do(t, h, "DELETE", "/v1/keys/greeting", ""); rec.Code != http.StatusNoContent {
		t.Fatalf("delete: %d", rec.Code)
	}
	if rec := do(t, h, "GET", "/v1/keys/greeting", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("get after delete: %d", rec.Code)
	}
}

func TestBadTTL(t *testing.T) {
	h := New(store.New()).Handler()
	for _, q := range []string{"abc", "-5"} {
		if rec := do(t, h, "PUT", "/v1/keys/k?ttl="+q, "v"); rec.Code != http.StatusBadRequest {
			t.Fatalf("ttl=%s: got %d, want 400", q, rec.Code)
		}
	}
}

func TestMissingKeyIs404(t *testing.T) {
	h := New(store.New()).Handler()
	if rec := do(t, h, "GET", "/v1/keys/nope", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("got %d", rec.Code)
	}
	if rec := do(t, h, "DELETE", "/v1/keys/nope", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("got %d", rec.Code)
	}
}

func TestHealthAndReadiness(t *testing.T) {
	srv := New(store.New())
	h := srv.Handler()
	if rec := do(t, h, "GET", "/healthz", ""); rec.Code != http.StatusOK {
		t.Fatalf("healthz: %d", rec.Code)
	}
	if rec := do(t, h, "GET", "/readyz", ""); rec.Code != http.StatusOK {
		t.Fatalf("readyz: %d", rec.Code)
	}
	srv.SetReady(false)
	if rec := do(t, h, "GET", "/readyz", ""); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("readyz while draining: %d", rec.Code)
	}
}

func TestOversizedValueRejected(t *testing.T) {
	h := New(store.New()).Handler()
	big := strings.Repeat("x", maxValueBytes+1)
	if rec := do(t, h, "PUT", "/v1/keys/big", big); rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("got %d, want 413", rec.Code)
	}
}

type stubBackend struct{ err error }

func (b stubBackend) Put(context.Context, string, []byte, time.Duration) error { return b.err }
func (b stubBackend) Get(context.Context, string, bool) ([]byte, bool, error) {
	return nil, false, b.err
}
func (b stubBackend) Delete(context.Context, string) (bool, error) { return false, b.err }

func TestBackendErrorsRedirectOrRetry(t *testing.T) {
	noFollow := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	call := func(err error, method, path string) *http.Response {
		ts := httptest.NewServer(NewWithBackend(stubBackend{err}).Handler())
		defer ts.Close()
		req, _ := http.NewRequest(method, ts.URL+path, strings.NewReader("v"))
		resp, e := noFollow.Do(req)
		if e != nil {
			t.Fatal(e)
		}
		resp.Body.Close()
		return resp
	}
	for _, m := range []string{http.MethodPut, http.MethodGet, http.MethodDelete} {
		r := call(&NotLeaderError{LeaderHTTP: "http://leader:8080"}, m, "/v1/keys/a?ttl=5")
		if r.StatusCode != http.StatusTemporaryRedirect || r.Header.Get("Location") != "http://leader:8080/v1/keys/a?ttl=5" {
			t.Errorf("%s: got %d Location=%q, want 307 to leader with query kept", m, r.StatusCode, r.Header.Get("Location"))
		}
		r = call(&NotLeaderError{}, m, "/v1/keys/a")
		if r.StatusCode != http.StatusServiceUnavailable || r.Header.Get("Retry-After") == "" {
			t.Errorf("%s: unknown leader: got %d, want 503 with Retry-After", m, r.StatusCode)
		}
	}
}
