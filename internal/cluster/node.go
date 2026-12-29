// Package cluster replicates the TTL store across nodes with Raft
// (github.com/hashicorp/raft). Writes go through the replicated log and are
// acknowledged only after a majority has them; reads are linearizable on the
// leader unless the caller asks for a possibly-stale local read.
package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	boltdb "github.com/hashicorp/raft-boltdb/v2"

	"github.com/ROHAN-BHUTANI/ttl-kv-service/internal/api"
	"github.com/ROHAN-BHUTANI/ttl-kv-service/internal/store"
)

// Peer describes one cluster member.
type Peer struct {
	ID       string
	RaftAddr string // host:port other nodes dial for Raft RPCs
	HTTPAddr string // base URL clients use, e.g. http://n1:8080; used for redirects
}

// Config configures a Node.
type Config struct {
	ID    string
	Peers []Peer // the full, static membership including this node

	// BindAddr is where the Raft TCP transport listens (default: this node's
	// RaftAddr). Ignored when Transport is set.
	BindAddr string
	// DataDir holds the Raft log and snapshots. Empty means in-memory only
	// (no durability, nothing survives a restart).
	DataDir string
	// Transport overrides the TCP transport (tests use an in-memory one so
	// they can inject partitions).
	Transport raft.Transport

	// Optional Raft tuning; zero values keep the library defaults.
	HeartbeatTimeout, ElectionTimeout, LeaderLeaseTimeout, CommitTimeout time.Duration
	SnapshotThreshold                                                    uint64
	SnapshotInterval                                                     time.Duration
	TrailingLogs                                                         uint64

	LogOutput io.Writer // Raft logs; nil discards
	Store     *store.Store
}

// ErrNoLeader means no leader is currently known; the caller should retry.
var ErrNoLeader = errors.New("no leader elected yet")

const applyTimeout = 5 * time.Second

// Node is one member of the cluster. It implements api.Backend.
type Node struct {
	cfg    Config
	raft   *raft.Raft
	st     *store.Store
	http   map[raft.ServerID]string
	closer []func() error

	// leaderReady is true once this node, as leader, has applied everything
	// committed in earlier terms (see watchLeadership).
	leaderReady atomic.Bool
	stop        chan struct{}
	done        chan struct{}
}

var _ api.Backend = (*Node)(nil)

// New starts a node. If the node has no prior Raft state it bootstraps the
// static configuration in cfg.Peers; every member does the same, which the
// library supports as long as the configurations are identical.
func New(cfg Config) (*Node, error) {
	if cfg.Store == nil {
		cfg.Store = store.New()
	}
	n := &Node{cfg: cfg, st: cfg.Store, http: map[raft.ServerID]string{}, stop: make(chan struct{}), done: make(chan struct{})}
	var self *Peer
	var servers []raft.Server
	for i := range cfg.Peers {
		p := cfg.Peers[i]
		n.http[raft.ServerID(p.ID)] = p.HTTPAddr
		servers = append(servers, raft.Server{ID: raft.ServerID(p.ID), Address: raft.ServerAddress(p.RaftAddr)})
		if p.ID == cfg.ID {
			self = &cfg.Peers[i]
		}
	}
	if self == nil {
		return nil, fmt.Errorf("cluster: node %q is not in the peer list", cfg.ID)
	}

	rc := raft.DefaultConfig()
	rc.LocalID = raft.ServerID(cfg.ID)
	logOut := cfg.LogOutput
	if logOut == nil {
		logOut = io.Discard
	}
	rc.Logger = hclog.New(&hclog.LoggerOptions{Name: "raft:" + cfg.ID, Output: logOut, Level: hclog.Info})
	if cfg.HeartbeatTimeout > 0 {
		rc.HeartbeatTimeout = cfg.HeartbeatTimeout
	}
	if cfg.ElectionTimeout > 0 {
		rc.ElectionTimeout = cfg.ElectionTimeout
	}
	if cfg.LeaderLeaseTimeout > 0 {
		rc.LeaderLeaseTimeout = cfg.LeaderLeaseTimeout
	}
	if cfg.CommitTimeout > 0 {
		rc.CommitTimeout = cfg.CommitTimeout
	}
	if cfg.SnapshotThreshold > 0 {
		rc.SnapshotThreshold = cfg.SnapshotThreshold
	}
	if cfg.SnapshotInterval > 0 {
		rc.SnapshotInterval = cfg.SnapshotInterval
	}
	if cfg.TrailingLogs > 0 {
		rc.TrailingLogs = cfg.TrailingLogs
	}

	var (
		logs  raft.LogStore
		stab  raft.StableStore
		snaps raft.SnapshotStore
	)
	if cfg.DataDir == "" {
		mem := raft.NewInmemStore()
		logs, stab, snaps = mem, mem, raft.NewInmemSnapshotStore()
	} else {
		if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
			return nil, err
		}
		bs, err := boltdb.NewBoltStore(filepath.Join(cfg.DataDir, "raft.db"))
		if err != nil {
			return nil, fmt.Errorf("cluster: open raft log: %w", err)
		}
		n.closer = append(n.closer, bs.Close)
		fs, err := raft.NewFileSnapshotStoreWithLogger(cfg.DataDir, 2, rc.Logger)
		if err != nil {
			_ = n.closeAll()
			return nil, err
		}
		logs, stab, snaps = bs, bs, fs
	}

	trans := cfg.Transport
	if trans == nil {
		bind := cfg.BindAddr
		if bind == "" {
			bind = self.RaftAddr
		}
		// The library needs a concrete IP to advertise, so resolve the
		// configured host (it may be a container name that is not resolvable
		// for a moment after start-up).
		adv, err := resolveTCP(self.RaftAddr)
		if err != nil {
			_ = n.closeAll()
			return nil, fmt.Errorf("cluster: resolve %q: %w", self.RaftAddr, err)
		}
		t, err := raft.NewTCPTransportWithLogger(bind, adv, 3, 10*time.Second, rc.Logger)
		if err != nil {
			_ = n.closeAll()
			return nil, fmt.Errorf("cluster: raft transport: %w", err)
		}
		n.closer = append(n.closer, t.Close)
		trans = t
	}

	r, err := raft.NewRaft(rc, &fsm{st: cfg.Store}, logs, stab, snaps, trans)
	if err != nil {
		_ = n.closeAll()
		return nil, fmt.Errorf("cluster: start raft: %w", err)
	}
	n.raft = r

	has, err := raft.HasExistingState(logs, stab, snaps)
	if err != nil {
		_ = n.Close()
		return nil, err
	}
	if !has {
		if err := r.BootstrapCluster(raft.Configuration{Servers: servers}).Error(); err != nil {
			_ = n.Close()
			return nil, fmt.Errorf("cluster: bootstrap: %w", err)
		}
	}
	go n.watchLeadership()
	return n, nil
}

func resolveTCP(addr string) (*net.TCPAddr, error) {
	var err error
	for i := 0; i < 30; i++ {
		var a *net.TCPAddr
		if a, err = net.ResolveTCPAddr("tcp", addr); err == nil {
			return a, nil
		}
		time.Sleep(time.Second)
	}
	return nil, err
}

// watchLeadership runs a Barrier each time this node wins an election. A new
// leader's state machine may still be missing entries committed under the
// previous leader; Barrier returns only after they are all applied, and until
// then linearizable reads are refused.
func (n *Node) watchLeadership() {
	defer close(n.done)
	ch := n.raft.LeaderCh()
	for {
		select {
		case <-n.stop:
			return
		case isLeader := <-ch:
			n.leaderReady.Store(false)
			for isLeader {
				if err := n.raft.Barrier(applyTimeout).Error(); err == nil {
					n.leaderReady.Store(true)
					break
				}
				select {
				case <-n.stop:
					return
				case isLeader = <-ch:
					n.leaderReady.Store(false)
				case <-time.After(50 * time.Millisecond):
				}
			}
		}
	}
}

// Close stops the node. It does not remove its data.
func (n *Node) Close() error {
	select {
	case <-n.stop:
	default:
		close(n.stop)
	}
	var first error
	if n.raft != nil {
		first = n.raft.Shutdown().Error()
		<-n.done
	}
	if err := n.closeAll(); first == nil {
		first = err
	}
	return first
}

func (n *Node) closeAll() error {
	var first error
	for _, c := range n.closer {
		if err := c(); err != nil && first == nil {
			first = err
		}
	}
	n.closer = nil
	return first
}

// Store exposes the local replica (for tests and the janitor).
func (n *Node) Store() *store.Store { return n.st }

// IsLeader reports whether this node currently believes it is the leader.
func (n *Node) IsLeader() bool { return n.raft.State() == raft.Leader }

// LeaderID returns the ID of the current leader, or "" if unknown.
func (n *Node) LeaderID() string {
	_, id := n.raft.LeaderWithID()
	return string(id)
}

// AppliedIndex is the last log index applied to the local store.
func (n *Node) AppliedIndex() uint64 { return n.raft.AppliedIndex() }

func (n *Node) notLeader() error {
	_, id := n.raft.LeaderWithID()
	if id == "" {
		return fmt.Errorf("%w", ErrNoLeader)
	}
	return &api.NotLeaderError{LeaderHTTP: n.http[id]}
}

// Put replicates a write and returns after a majority has committed it.
func (n *Node) Put(_ context.Context, key string, value []byte, ttl time.Duration) error {
	c := command{Op: "set", Key: key, Value: value}
	if ttl > 0 {
		if ttl > store.MaxTTL {
			ttl = store.MaxTTL
		}
		c.ExpiresAt = time.Now().Add(ttl)
	}
	_, err := n.apply(c)
	return err
}

// Delete replicates a delete and reports whether the key existed.
func (n *Node) Delete(_ context.Context, key string) (bool, error) {
	res, err := n.apply(command{Op: "del", Key: key})
	if err != nil {
		return false, err
	}
	return res.(bool), nil
}

func (n *Node) apply(c command) (any, error) {
	if n.raft.State() != raft.Leader {
		return nil, n.notLeader()
	}
	data, err := json.Marshal(c)
	if err != nil {
		return nil, err
	}
	f := n.raft.Apply(data, applyTimeout)
	if err := f.Error(); err != nil {
		switch {
		case errors.Is(err, raft.ErrNotLeader):
			// Rejected before it entered the log: safe to redirect.
			return nil, n.notLeader()
		case errors.Is(err, raft.ErrLeadershipLost):
			return nil, fmt.Errorf("leadership lost; the write may or may not have been committed: %w", err)
		}
		return nil, err
	}
	return f.Response(), nil
}

// Get returns a key. With stale=false it is linearizable: only the leader
// answers, after confirming a majority still recognises it. With stale=true
// any node answers from its local replica, which may lag.
func (n *Node) Get(_ context.Context, key string, stale bool) ([]byte, bool, error) {
	if !stale {
		if n.raft.State() != raft.Leader {
			return nil, false, n.notLeader()
		}
		if !n.leaderReady.Load() {
			return nil, false, errors.New("leader is still catching up; retry")
		}
		if err := n.raft.VerifyLeader().Error(); err != nil {
			return nil, false, n.notLeaderOr(err)
		}
	}
	v, ok := n.st.Get(key)
	return v, ok, nil
}

func (n *Node) notLeaderOr(err error) error {
	if errors.Is(err, raft.ErrNotLeader) || errors.Is(err, raft.ErrLeadershipLost) {
		return n.notLeader()
	}
	return err
}
