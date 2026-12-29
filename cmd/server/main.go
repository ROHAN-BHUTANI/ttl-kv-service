package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/ROHAN-BHUTANI/ttl-kv-service/internal/api"
	"github.com/ROHAN-BHUTANI/ttl-kv-service/internal/cluster"
	"github.com/ROHAN-BHUTANI/ttl-kv-service/internal/store"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	addr := getenv("ADDR", ":8080")
	st := store.New()
	srv := api.New(st)
	// With PEERS set the node joins a Raft cluster; without it the server is
	// the original standalone, non-replicated store.
	if peers := os.Getenv("PEERS"); peers != "" {
		ps, err := parsePeers(peers)
		if err != nil {
			log.Error("bad PEERS", "err", err)
			os.Exit(1)
		}
		node, err := cluster.New(cluster.Config{
			ID:        os.Getenv("NODE_ID"),
			Peers:     ps,
			BindAddr:  getenv("RAFT_BIND", ""),
			DataDir:   os.Getenv("DATA_DIR"),
			Store:     st,
			LogOutput: os.Stderr,
		})
		if err != nil {
			log.Error("cluster start failed", "err", err)
			os.Exit(1)
		}
		defer node.Close()
		srv = api.NewWithBackend(node)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go st.RunJanitor(ctx, 30*time.Second)

	httpSrv := &http.Server{
		Addr:              addr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
	}

	go func() {
		log.Info("listening", "addr", addr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("server failed", "err", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	log.Info("shutdown requested; failing readiness and draining")
	srv.SetReady(false)
	time.Sleep(3 * time.Second) // let the Service remove this pod from its endpoints

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		log.Error("graceful shutdown failed", "err", err)
	}
	log.Info("bye")
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// parsePeers parses "id=raftHost:port=http://httpHost:port,..." .
func parsePeers(s string) ([]cluster.Peer, error) {
	var out []cluster.Peer
	for _, item := range strings.Split(s, ",") {
		f := strings.SplitN(strings.TrimSpace(item), "=", 3)
		if len(f) != 3 || f[0] == "" || f[1] == "" || f[2] == "" {
			return nil, errors.New("want id=raftAddr=httpURL, got " + item)
		}
		out = append(out, cluster.Peer{ID: f[0], RaftAddr: f[1], HTTPAddr: f[2]})
	}
	return out, nil
}
