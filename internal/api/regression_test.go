package api

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ROHAN-BHUTANI/ttl-kv-service/internal/store"
)

// ---------------------------------------------------------------------------
// Regression: a huge ?ttl= used to overflow time.Duration, wrap negative, and
// be stored as "never expires". It must now be rejected with 400 and must not
// create the key.
// ---------------------------------------------------------------------------
func TestRegressionTTLOverflowIsRejected(t *testing.T) {
	secs := int64(9223372037) // > MaxInt64/1e9: the old conversion wrapped negative here
	if time.Duration(secs)*time.Second > 0 {
		t.Skip("no overflow on this platform; nothing to reproduce")
	}
	h := New(store.New()).Handler()

	rec := do(t, h, "PUT", "/v1/keys/k?ttl="+strconv.FormatInt(secs, 10), "v")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("overflowing ttl: got %d, want 400", rec.Code)
	}
	if rec := do(t, h, "GET", "/v1/keys/k", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("rejected PUT must not store the key, GET gave %d", rec.Code)
	}
}

func TestTTLQueryBoundaries(t *testing.T) {
	max := strconv.FormatInt(maxTTLSeconds, 10)
	over := strconv.FormatInt(maxTTLSeconds+1, 10)
	cases := []struct {
		ttl  string
		want int
	}{
		{"", http.StatusNoContent},
		{"0", http.StatusNoContent},
		{"1", http.StatusNoContent},
		{max, http.StatusNoContent},
		{over, http.StatusBadRequest},
		{"9223372036854775807", http.StatusBadRequest},  // MaxInt64
		{"99999999999999999999", http.StatusBadRequest}, // does not fit in int
		{"9223372037", http.StatusBadRequest},           // old overflow point
		{"-1", http.StatusBadRequest},
		{"abc", http.StatusBadRequest},
		{"1.5", http.StatusBadRequest},
		{"1e3", http.StatusBadRequest},
		{"%205", http.StatusBadRequest}, // " 5"
	}
	for _, tc := range cases {
		t.Run("ttl="+tc.ttl, func(t *testing.T) {
			h := New(store.New()).Handler()
			path := "/v1/keys/k"
			if tc.ttl != "" {
				path += "?ttl=" + tc.ttl
			}
			if rec := do(t, h, "PUT", path, "v"); rec.Code != tc.want {
				t.Fatalf("got %d, want %d (body %s)", rec.Code, tc.want, rec.Body.String())
			}
		})
	}
}

func TestParseTTLMessages(t *testing.T) {
	if _, err := parseTTL("nope"); !errors.Is(err, errTTLSyntax) {
		t.Fatalf("syntax error not reported: %v", err)
	}
	if _, err := parseTTL(strconv.FormatInt(maxTTLSeconds+1, 10)); !errors.Is(err, errTTLRange) {
		t.Fatalf("range error not reported: %v", err)
	}
	if d, err := parseTTL(""); err != nil || d != 0 {
		t.Fatalf("empty ttl = %v,%v want 0,nil", d, err)
	}
}

// Regression: an integer too large for int used to be reported as a generic
// syntax error ("must be a non-negative integer"). It is a well-formed integer,
// so it must get the maximum-TTL (range) error. A huge negative integer is
// still a syntax error because negative ttl values are never valid.
func TestParseTTLIntegerOverflowIsRangeError(t *testing.T) {
	cases := []struct {
		in   string
		want error
	}{
		{"99999999999999999999", errTTLRange},   // does not fit in int
		{"+99999999999999999999", errTTLRange},  // explicit plus sign
		{"9223372036854775808", errTTLRange},    // MaxInt64 + 1
		{"-99999999999999999999", errTTLSyntax}, // huge negative: never valid
		{"-1", errTTLSyntax},
		{"abc", errTTLSyntax},
		{"1e3", errTTLSyntax},
	}
	for _, tc := range cases {
		if _, err := parseTTL(tc.in); !errors.Is(err, tc.want) {
			t.Fatalf("parseTTL(%q) error = %v, want %v", tc.in, err, tc.want)
		}
	}
}

// The HTTP response for an integer that does not fit in int must still be 400,
// and must carry the maximum-TTL message rather than the generic one.
func TestHugeIntegerTTLResponseNamesTheMaximum(t *testing.T) {
	h := New(store.New()).Handler()
	rec := do(t, h, "PUT", "/v1/keys/k?ttl=99999999999999999999", "v")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("got %d, want 400", rec.Code)
	}
	if body := rec.Body.String(); !strings.Contains(body, "must not exceed") {
		t.Fatalf("expected the maximum-ttl message, got %s", body)
	}
	rec = do(t, h, "PUT", "/v1/keys/k?ttl=-99999999999999999999", "v")
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "non-negative integer") {
		t.Fatalf("huge negative ttl: got %d %s, want 400 with the non-negative message", rec.Code, rec.Body.String())
	}
}

// Property: parseTTL never panics, and any accepted value is within [0, MaxTTL].
func FuzzParseTTL(f *testing.F) {
	for _, s := range []string{"", "0", "1", "-1", "abc", "9223372037", "9223372036854775807",
		"99999999999999999999", strconv.FormatInt(maxTTLSeconds, 10), strconv.FormatInt(maxTTLSeconds+1, 10), "+5", " 5", "1e3"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, q string) {
		d, err := parseTTL(q)
		if err != nil {
			return
		}
		if d < 0 || d > store.MaxTTL {
			t.Fatalf("parseTTL(%q) = %v, outside [0, MaxTTL]", q, d)
		}
	})
}

// ---------------------------------------------------------------------------
// Request-body error handling.
// ---------------------------------------------------------------------------
type failingBody struct{}

func (failingBody) Read([]byte) (int, error) { return 0, errors.New("connection reset by peer") }

func TestBodyReadFailureIs400Not413(t *testing.T) {
	h := New(store.New()).Handler()
	req := httptest.NewRequest("PUT", "/v1/keys/k", failingBody{})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("unreadable body: got %d, want 400 (body %s)", rec.Code, rec.Body.String())
	}
	if rec := do(t, h, "GET", "/v1/keys/k", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("failed PUT must not store anything, GET gave %d", rec.Code)
	}
}

func TestBodyAtLimitAcceptedOneOverRejected(t *testing.T) {
	h := New(store.New()).Handler()
	atLimit := strings.Repeat("x", maxValueBytes)
	if rec := do(t, h, "PUT", "/v1/keys/ok", atLimit); rec.Code != http.StatusNoContent {
		t.Fatalf("value of exactly %d bytes: got %d, want 204", maxValueBytes, rec.Code)
	}
	if rec := do(t, h, "PUT", "/v1/keys/big", atLimit+"x"); rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("one byte over the limit: got %d, want 413", rec.Code)
	}
	if rec := do(t, h, "GET", "/v1/keys/big", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("oversized PUT must not store anything, GET gave %d", rec.Code)
	}
}

// ---------------------------------------------------------------------------
// TTL behaviour end to end. The API package cannot inject a clock, so this
// uses a real 1 s TTL (the smallest the API accepts) and a short sleep.
// ---------------------------------------------------------------------------
func TestTTLExpiresThroughHTTP(t *testing.T) {
	h := New(store.New()).Handler()
	if rec := do(t, h, "PUT", "/v1/keys/temp?ttl=1", "v"); rec.Code != http.StatusNoContent {
		t.Fatalf("put with ttl: %d", rec.Code)
	}
	if rec := do(t, h, "PUT", "/v1/keys/forever", "v"); rec.Code != http.StatusNoContent {
		t.Fatalf("put without ttl: %d", rec.Code)
	}
	if rec := do(t, h, "GET", "/v1/keys/temp", ""); rec.Code != http.StatusOK {
		t.Fatalf("key must be readable before expiry, got %d", rec.Code)
	}
	time.Sleep(1200 * time.Millisecond)
	if rec := do(t, h, "GET", "/v1/keys/temp", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("key must be gone after ttl, got %d", rec.Code)
	}
	if rec := do(t, h, "GET", "/v1/keys/forever", ""); rec.Code != http.StatusOK {
		t.Fatalf("key without ttl must remain, got %d", rec.Code)
	}
}

// Concurrent clients, each with private keys: every PUT must be readable
// immediately afterwards and DELETE must be honoured.
func TestConcurrentPutGetDeleteOverHTTP(t *testing.T) {
	h := New(store.New()).Handler()
	const clients = 8
	const rounds = 300

	var wg sync.WaitGroup
	errs := make(chan string, clients)
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			for i := 0; i < rounds; i++ {
				key := fmt.Sprintf("/v1/keys/c%d-%d", c, i%25)
				val := fmt.Sprintf("v-%d-%d", c, i)
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, httptest.NewRequest("PUT", key+"?ttl=60", strings.NewReader(val)))
				if rec.Code != http.StatusNoContent {
					errs <- fmt.Sprintf("put %s: %d", key, rec.Code)
					return
				}
				rec = httptest.NewRecorder()
				h.ServeHTTP(rec, httptest.NewRequest("GET", key, nil))
				body, _ := io.ReadAll(rec.Body)
				if rec.Code != http.StatusOK || string(body) != val {
					errs <- fmt.Sprintf("get %s: %d %q want %q", key, rec.Code, body, val)
					return
				}
				if i%5 == 0 {
					rec = httptest.NewRecorder()
					h.ServeHTTP(rec, httptest.NewRequest("DELETE", key, nil))
					if rec.Code != http.StatusNoContent {
						errs <- fmt.Sprintf("delete %s: %d", key, rec.Code)
						return
					}
					// 204 alone does not prove the key is gone: verify it.
					rec = httptest.NewRecorder()
					h.ServeHTTP(rec, httptest.NewRequest("GET", key, nil))
					if rec.Code != http.StatusNotFound {
						errs <- fmt.Sprintf("get %s after delete: %d, want 404", key, rec.Code)
						return
					}
				}
			}
		}(c)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatal(e)
	}
}
