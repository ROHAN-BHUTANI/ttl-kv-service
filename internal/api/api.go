// Package api exposes the store over HTTP.
package api

import (
	"encoding/json"
	"errors"
	"expvar"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ROHAN-BHUTANI/ttl-kv-service/internal/store"
)

const maxValueBytes = 1 << 20 // 1 MiB

var (
	reqCount = expvar.NewInt("requests_total")
	errCount = expvar.NewInt("errors_total")
)

// Server wires HTTP routes to a Store.
type Server struct {
	store atomic.Pointer[store.Store] // nil until Attach
	ready atomic.Bool
}

// New returns a Server that is ready immediately, backed by s.
func New(s *store.Store) *Server {
	srv := &Server{}
	srv.Attach(s)
	return srv
}

// NewStarting returns a Server that is not ready and has no store yet: the
// liveness endpoint answers, /readyz answers 503 and the key endpoints answer
// 503, until Attach is called. Use it while a persistent store is being
// recovered. If recovery fails, the caller never attaches a store, so the
// Server never reports ready.
func NewStarting() *Server { return &Server{} }

// Attach gives the Server its store and marks it ready. It is the point at which
// the service starts accepting traffic, so call it only after recovery and any
// other required setup have completed.
func (s *Server) Attach(st *store.Store) {
	s.store.Store(st)
	s.ready.Store(true)
}

// SetReady flips the readiness signal (used during graceful shutdown so the
// load balancer stops sending traffic before the process exits).
func (s *Server) SetReady(v bool) { s.ready.Store(v) }

// Handler returns the routed handler.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /v1/keys/{key}", s.put)
	mux.HandleFunc("GET /v1/keys/{key}", s.get)
	mux.HandleFunc("DELETE /v1/keys/{key}", s.del)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK) // liveness: process is up
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		// Ready means: not draining, a store is attached (recovery has finished),
		// and the log, if there is one, has not permanently failed (which would
		// make every write fail; reads still work).
		if st := s.store.Load(); s.ready.Load() && st != nil && st.LogFailure() == nil {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	mux.Handle("GET /metrics", expvar.Handler())
	return count(mux)
}

func count(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqCount.Add(1)
		next.ServeHTTP(w, r)
	})
}

// maxTTLSeconds is the largest ttl the API accepts, in seconds.
const maxTTLSeconds = int64(store.MaxTTL / time.Second)

var (
	errTTLSyntax = errors.New("ttl must be a non-negative integer (seconds)")
	errTTLRange  = fmt.Errorf("ttl must not exceed %d seconds", maxTTLSeconds)
)

// parseTTL converts the ?ttl= query value into a duration. An empty value
// means "no expiry". Converting before range-checking would overflow
// time.Duration for large inputs, so the range check happens on the integer.
func parseTTL(q string) (time.Duration, error) {
	if q == "" {
		return 0, nil
	}
	secs, err := strconv.Atoi(q)
	if err != nil {
		// A well-formed positive integer that does not fit in int is a range
		// problem, not a syntax problem. A huge negative one stays a syntax
		// error because negative ttl values are never valid.
		if errors.Is(err, strconv.ErrRange) && !strings.HasPrefix(q, "-") {
			return 0, errTTLRange
		}
		return 0, errTTLSyntax
	}
	if secs < 0 {
		return 0, errTTLSyntax
	}
	if int64(secs) > maxTTLSeconds {
		return 0, errTTLRange
	}
	return time.Duration(secs) * time.Second, nil
}

// kv returns the attached store, or answers 503 and returns nil while the
// service is still starting.
func (s *Server) kv(w http.ResponseWriter) *store.Store {
	st := s.store.Load()
	if st == nil {
		httpError(w, "service is starting", http.StatusServiceUnavailable)
	}
	return st
}

func (s *Server) put(w http.ResponseWriter, r *http.Request) {
	st := s.kv(w)
	if st == nil {
		return
	}
	key := r.PathValue("key")
	if lim := st.MaxKeyBytes(); lim > 0 && len(key) > lim {
		httpError(w, fmt.Sprintf("key too long (max %d bytes)", lim), http.StatusBadRequest)
		return
	}
	ttl, err := parseTTL(r.URL.Query().Get("ttl"))
	if err != nil {
		httpError(w, err.Error(), http.StatusBadRequest)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxValueBytes))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			httpError(w, "value too large (max 1 MiB)", http.StatusRequestEntityTooLarge)
			return
		}
		httpError(w, "could not read request body", http.StatusBadRequest)
		return
	}
	if err := st.Set(key, body, ttl); err != nil {
		httpError(w, "storage failure: the write was not applied", http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	st := s.kv(w)
	if st == nil {
		return
	}
	v, ok := st.Get(r.PathValue("key"))
	if !ok {
		httpError(w, "key not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	_, _ = w.Write(v)
}

func (s *Server) del(w http.ResponseWriter, r *http.Request) {
	st := s.kv(w)
	if st == nil {
		return
	}
	existed, err := st.Delete(r.PathValue("key"))
	if err != nil {
		httpError(w, "storage failure: the delete was not applied", http.StatusInternalServerError)
		return
	}
	if !existed {
		httpError(w, "key not found", http.StatusNotFound)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func httpError(w http.ResponseWriter, msg string, code int) {
	errCount.Add(1)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}
