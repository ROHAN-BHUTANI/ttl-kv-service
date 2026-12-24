// Package api exposes the store over HTTP.
package api

import (
	"context"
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

// Backend is what the HTTP layer needs from a data store. The standalone
// server uses an in-process store; the replicated server uses a Raft node.
type Backend interface {
	Put(ctx context.Context, key string, value []byte, ttl time.Duration) error
	// Get with stale=false must be linearizable; stale=true may be served
	// from local state that lags the leader.
	Get(ctx context.Context, key string, stale bool) ([]byte, bool, error)
	Delete(ctx context.Context, key string) (bool, error)
}

// NotLeaderError tells the HTTP layer to redirect the client. LeaderHTTP is
// the leader's base URL, or empty when no leader is currently known.
type NotLeaderError struct{ LeaderHTTP string }

func (e *NotLeaderError) Error() string { return "not the leader" }

// Server wires HTTP routes to a Backend.
type Server struct {
	backend Backend
	ready   atomic.Bool
}

// New serves a standalone, non-replicated store.
func New(s *store.Store) *Server { return NewWithBackend(localBackend{s}) }

// NewWithBackend serves any Backend.
func NewWithBackend(b Backend) *Server {
	srv := &Server{backend: b}
	srv.ready.Store(true)
	return srv
}

type localBackend struct{ s *store.Store }

func (l localBackend) Put(_ context.Context, k string, v []byte, ttl time.Duration) error {
	l.s.Set(k, v, ttl)
	return nil
}

func (l localBackend) Get(_ context.Context, k string, _ bool) ([]byte, bool, error) {
	v, ok := l.s.Get(k)
	return v, ok, nil
}

func (l localBackend) Delete(_ context.Context, k string) (bool, error) {
	return l.s.Delete(k), nil
}

// backendError maps a Backend failure to a response: redirect to the leader,
// or 503 so the client retries.
func backendError(w http.ResponseWriter, r *http.Request, err error) {
	var nl *NotLeaderError
	if errors.As(err, &nl) && nl.LeaderHTTP != "" {
		errCount.Add(1)
		http.Redirect(w, r, nl.LeaderHTTP+r.URL.RequestURI(), http.StatusTemporaryRedirect)
		return
	}
	w.Header().Set("Retry-After", "1")
	httpError(w, err.Error(), http.StatusServiceUnavailable)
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
		if s.ready.Load() { // readiness: willing to take traffic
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

func (s *Server) put(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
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
	if err := s.backend.Put(r.Context(), key, body, ttl); err != nil {
		backendError(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	v, ok, err := s.backend.Get(r.Context(), r.PathValue("key"), r.URL.Query().Get("stale") == "true")
	if err != nil {
		backendError(w, r, err)
		return
	}
	if !ok {
		httpError(w, "key not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	_, _ = w.Write(v)
}

func (s *Server) del(w http.ResponseWriter, r *http.Request) {
	ok, err := s.backend.Delete(r.Context(), r.PathValue("key"))
	if err != nil {
		backendError(w, r, err)
		return
	}
	if !ok {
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
