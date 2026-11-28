package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/ROHAN-BHUTANI/ttl-kv-service/internal/api"
	"github.com/ROHAN-BHUTANI/ttl-kv-service/internal/store"
	"github.com/ROHAN-BHUTANI/ttl-kv-service/internal/wal"
)

// Exit codes: 1 is a runtime failure (recovery failed, the port is taken, the log
// could not be closed cleanly); 2 is a configuration error.
const (
	exitFailure = 1
	exitConfig  = 2
)

func main() { os.Exit(run(os.Getenv)) }

// defaultCompactBytes is the log size at which compaction starts (64 MiB).
const defaultCompactBytes = 64 << 20

// persistence is the parsed persistence configuration.
type persistence struct {
	store.Options
	// CompactEvery is how often the background compactor checks whether to run.
	CompactEvery time.Duration
}

// persistenceConfig reads the persistence settings. Persistence is off, and the
// result is nil, unless DATA_DIR is set:
//
//	DATA_DIR                directory for the write-ahead log (enables persistence)
//	FSYNC_POLICY            always (default) | interval | none
//	FSYNC_INTERVAL          sync period for the interval policy, e.g. 100ms (default 100ms)
//	COMPACT_BYTES           log size that triggers compaction (default 64MiB); 0 disables
//	COMPACT_CHECK_INTERVAL  how often to check the trigger, e.g. 5s (default 5s)
//
// Settings that would have no effect are rejected rather than ignored, so a
// typo cannot silently run the service without the persistence that was intended.
func persistenceConfig(getenv func(string) string) (*persistence, error) {
	dir := strings.TrimSpace(getenv("DATA_DIR"))
	policy := strings.ToLower(strings.TrimSpace(getenv("FSYNC_POLICY")))
	interval := strings.TrimSpace(getenv("FSYNC_INTERVAL"))
	compactBytes := strings.TrimSpace(getenv("COMPACT_BYTES"))
	compactEvery := strings.TrimSpace(getenv("COMPACT_CHECK_INTERVAL"))

	if dir == "" {
		if policy != "" || interval != "" || compactBytes != "" || compactEvery != "" {
			return nil, errors.New("FSYNC_POLICY, FSYNC_INTERVAL, COMPACT_BYTES or COMPACT_CHECK_INTERVAL is set but DATA_DIR is not: refusing to start with persistence silently disabled")
		}
		return nil, nil
	}

	opts := &persistence{Options: store.Options{Dir: dir, CompactBytes: defaultCompactBytes}, CompactEvery: 5 * time.Second}
	switch policy {
	case "", "always":
		opts.Policy = wal.SyncAlways
	case "none":
		opts.Policy = wal.SyncNone
	case "interval":
		opts.Policy = wal.SyncInterval
		opts.Interval = 100 * time.Millisecond
	default:
		return nil, fmt.Errorf("FSYNC_POLICY must be always, interval or none, got %q", policy)
	}
	if interval != "" {
		if opts.Policy != wal.SyncInterval {
			return nil, errors.New("FSYNC_INTERVAL only applies when FSYNC_POLICY=interval")
		}
		d, err := time.ParseDuration(interval)
		if err != nil || d <= 0 {
			return nil, fmt.Errorf("FSYNC_INTERVAL must be a positive duration such as 100ms, got %q", interval)
		}
		opts.Interval = d
	}
	if compactBytes != "" {
		n, err := strconv.ParseInt(compactBytes, 10, 64)
		if err != nil || n < 0 {
			return nil, fmt.Errorf("COMPACT_BYTES must be a non-negative integer (0 disables compaction), got %q", compactBytes)
		}
		opts.CompactBytes = n
	}
	if compactEvery != "" {
		if opts.CompactBytes == 0 {
			return nil, errors.New("COMPACT_CHECK_INTERVAL has no effect while COMPACT_BYTES=0 disables compaction")
		}
		d, err := time.ParseDuration(compactEvery)
		if err != nil || d <= 0 {
			return nil, fmt.Errorf("COMPACT_CHECK_INTERVAL must be a positive duration such as 5s, got %q", compactEvery)
		}
		opts.CompactEvery = d
	}
	return opts, nil
}

func envOr(getenv func(string) string, k, def string) string {
	if v := getenv(k); v != "" {
		return v
	}
	return def
}

func run(getenv func(string) string) int {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	pcfg, err := persistenceConfig(getenv)
	if err != nil {
		log.Error("invalid persistence configuration", "err", err)
		return exitConfig
	}
	addr := envOr(getenv, "ADDR", ":8080")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Without persistence the service is ready at once, exactly as before. With
	// persistence it listens immediately (so liveness answers during a long
	// replay) but stays unready until recovery has completed and the store is
	// attached.
	var srv *api.Server
	if pcfg == nil {
		st := store.New()
		srv = api.New(st)
		go st.RunJanitor(ctx, 30*time.Second)
	} else {
		srv = api.NewStarting()
	}

	httpSrv := &http.Server{
		Addr:              addr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
	}

	var exitCode atomic.Int32
	go func() {
		log.Info("listening", "addr", addr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("server failed", "err", err)
			exitCode.Store(exitFailure)
			stop()
		}
	}()

	opened := make(chan *store.Store, 1)
	recoveryDone := make(chan struct{})
	if pcfg == nil {
		close(recoveryDone)
	} else {
		go func() {
			defer close(recoveryDone)
			log.Info("recovering from the write-ahead log", "dir", pcfg.Dir, "fsync", pcfg.Policy.String())
			st, err := store.Open(pcfg.Options)
			if err != nil {
				// Fail closed: never attach, so the service never reports ready.
				log.Error("recovery failed; the service will not become ready", "err", err)
				exitCode.Store(exitFailure)
				stop()
				return
			}
			rec := st.Recovery()
			if rec.TruncatedTail != nil {
				log.Warn("removed an incomplete final write from the log",
					"offset", rec.TruncatedTail.Offset, "bytes", rec.TruncatedTail.Bytes, "kind", rec.TruncatedTail.Kind.String())
			}
			log.Info("recovery complete; service is ready",
				"records", rec.Records, "keys", rec.Keys, "initialised", rec.Initialised)
			opened <- st
			srv.Attach(st)
			go st.RunJanitor(ctx, 30*time.Second)
			if pcfg.CompactBytes > 0 {
				go st.RunCompactor(ctx, pcfg.CompactEvery, func(r store.CompactionResult, err error) {
					switch {
					case errors.Is(err, store.ErrStoreClosed):
					case err != nil:
						log.Error("log compaction failed", "err", err)
					default:
						log.Info("log compacted", "bytes_before", r.BytesBefore, "bytes_after", r.BytesAfter,
							"keys", r.Records, "writers_blocked_ms", r.Duration.Milliseconds())
					}
				})
			}
		}()
	}

	<-ctx.Done()
	if exitCode.Load() == 0 {
		log.Info("shutdown requested; failing readiness and draining")
		srv.SetReady(false)
		time.Sleep(3 * time.Second) // let the Service remove this pod from its endpoints
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		log.Error("graceful shutdown failed", "err", err)
	}

	select {
	case <-recoveryDone:
	case <-time.After(5 * time.Second):
		log.Warn("recovery was still running at shutdown; exiting without closing the log (the next start recovers it)")
	}
	code := int(exitCode.Load())
	select {
	case st := <-opened:
		if err := st.Close(); err != nil {
			log.Error("closing the log failed; the most recent writes may not be durable", "err", err)
			code = exitFailure
		}
	default:
	}
	log.Info("bye")
	return code
}
