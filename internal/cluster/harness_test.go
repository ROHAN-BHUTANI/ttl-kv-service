package cluster

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"

	"github.com/ROHAN-BHUTANI/ttl-kv-service/internal/api"
)

// The harness runs real Nodes (real Raft, real on-disk log, real HTTP API) in
// one process. Only the Raft transport is in-memory, because that lets tests
// cut and restore links between specific nodes.

type tnode struct {
	id       string
	addr     raft.ServerAddress
	httpAddr string
	dir      string
	trans    *raft.InmemTransport
	node     *Node
	srv      *httptest.Server
	down     bool
	cut      bool // partitioned from all other nodes
}

type tcluster struct {
	t     *testing.T
	nodes []*tnode
	peers []Peer
}

func fastRaft(c *Config) {
	c.HeartbeatTimeout = 100 * time.Millisecond
	c.ElectionTimeout = 100 * time.Millisecond
	c.LeaderLeaseTimeout = 100 * time.Millisecond
	c.CommitTimeout = 5 * time.Millisecond
}

func newTCluster(t *testing.T, n int, tune func(*Config)) *tcluster {
	t.Helper()
	tc := &tcluster{t: t}
	for i := 0; i < n; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		id := fmt.Sprintf("n%d", i+1)
		tn := &tnode{id: id, addr: raft.ServerAddress(id), httpAddr: l.Addr().String(), dir: filepath.Join(t.TempDir(), id)}
		l.Close() // reserve the port number; reopened in start
		tc.nodes = append(tc.nodes, tn)
		tc.peers = append(tc.peers, Peer{ID: id, RaftAddr: id, HTTPAddr: "http://" + tn.httpAddr})
	}
	for _, tn := range tc.nodes {
		tc.start(tn, tune)
	}
	tc.wire()
	t.Cleanup(func() {
		for _, tn := range tc.nodes {
			tc.stop(tn)
		}
	})
	return tc
}

func (tc *tcluster) start(tn *tnode, tune func(*Config)) {
	tc.t.Helper()
	_, trans := raft.NewInmemTransport(tn.addr)
	tn.trans = trans
	cfg := Config{ID: tn.id, Peers: tc.peers, DataDir: tn.dir, Transport: trans}
	fastRaft(&cfg)
	if tune != nil {
		tune(&cfg)
	}
	node, err := New(cfg)
	if err != nil {
		tc.t.Fatal(err)
	}
	tn.node = node
	l, err := net.Listen("tcp", tn.httpAddr)
	if err != nil {
		tc.t.Fatal(err)
	}
	tn.srv = &httptest.Server{Listener: l, Config: &http.Server{Handler: api.NewWithBackend(node).Handler()}}
	tn.srv.Start()
	tn.down = false
}

func (tc *tcluster) stop(tn *tnode) {
	if tn.down {
		return
	}
	tn.srv.Close()
	_ = tn.node.Close()
	_ = tn.trans.Close()
	tn.down = true
}

// kill stops a node; restart brings it back from its on-disk state.
func (tc *tcluster) kill(tn *tnode) { tc.stop(tn); tc.wire() }
func (tc *tcluster) restart(tn *tnode) {
	tc.start(tn, nil)
	tc.wire()
}

// wire rebuilds the in-memory links: every pair of live, uncut nodes is linked.
func (tc *tcluster) wire() {
	for _, a := range tc.nodes {
		if !a.down {
			a.trans.DisconnectAll()
		}
	}
	for _, a := range tc.nodes {
		for _, b := range tc.nodes {
			if a != b && !a.down && !b.down && !a.cut && !b.cut {
				a.trans.Connect(b.addr, b.trans)
			}
		}
	}
}

func (tc *tcluster) partition(tn *tnode) { tn.cut = true; tc.wire() }
func (tc *tcluster) heal(tn *tnode)      { tn.cut = false; tc.wire() }

func (tc *tcluster) live() []*tnode {
	var out []*tnode
	for _, tn := range tc.nodes {
		if !tn.down {
			out = append(out, tn)
		}
	}
	return out
}

// waitLeader waits for a node among those that are up and not cut off to be a
// ready leader.
func (tc *tcluster) waitLeader() *tnode {
	tc.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		for _, tn := range tc.live() {
			if !tn.cut && tn.node.IsLeader() && tn.node.leaderReady.Load() {
				return tn
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	tc.t.Fatal("no leader elected in 15s")
	return nil
}

// waitConverged waits until all live, connected nodes have applied the same
// log index and hold identical data, and returns that data.
func (tc *tcluster) waitConverged() map[string]string {
	tc.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	var last string
	for time.Now().Before(deadline) {
		ldr := tc.waitLeader()
		want := ldr.node.AppliedIndex()
		ref := dump(ldr)
		ok := true
		for _, tn := range tc.live() {
			if tn.cut {
				continue
			}
			if tn.node.AppliedIndex() < want {
				ok = false
				last = fmt.Sprintf("%s applied %d < leader %d", tn.id, tn.node.AppliedIndex(), want)
				break
			}
			if d := dump(tn); !equal(d, ref) {
				ok = false
				last = fmt.Sprintf("%s has %d keys, leader has %d", tn.id, len(d), len(ref))
				break
			}
		}
		if ok {
			return ref
		}
		time.Sleep(20 * time.Millisecond)
	}
	tc.t.Fatalf("nodes did not converge: %s", last)
	return nil
}

func dump(tn *tnode) map[string]string {
	m := map[string]string{}
	for _, it := range tn.node.Store().Items() {
		m[it.Key] = string(it.Value)
	}
	return m
}

func equal(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if bv, ok := b[k]; !ok || bv != v {
			return false
		}
	}
	return true
}

// client talks to the cluster over HTTP like a real client: it follows
// leader redirects and retries other nodes on failure. A write counts as
// acknowledged only if some node answered 204.
type client struct {
	tc   *tcluster
	http *http.Client
	mu   sync.Mutex
	acks map[string]string
	next int
}

func newClient(tc *tcluster) *client {
	return &client{tc: tc, http: &http.Client{Timeout: 3 * time.Second}, acks: map[string]string{}}
}

func (c *client) pick() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.next++
	return "http://" + c.tc.nodes[c.next%len(c.tc.nodes)].httpAddr
}

// put retries for up to budget; it records and returns true only on a 204.
func (c *client) put(key, val string, budget time.Duration) bool {
	deadline := time.Now().Add(budget)
	for time.Now().Before(deadline) {
		req, _ := http.NewRequest(http.MethodPut, c.pick()+"/v1/keys/"+key, bytes.NewReader([]byte(val)))
		resp, err := c.http.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusNoContent {
				c.mu.Lock()
				c.acks[key] = val
				c.mu.Unlock()
				return true
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	return false
}

// get does a linearizable read via any node (redirected to the leader).
func (c *client) get(key string) (string, int) {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := c.http.Get(c.pick() + "/v1/keys/" + key)
		if err == nil {
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode == 200 || resp.StatusCode == 404 {
				return string(b), resp.StatusCode
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	return "", 0
}

// writers runs n goroutines issuing unique-key writes until stop is closed.
func (c *client) writers(n int, stop <-chan struct{}) *sync.WaitGroup {
	var wg sync.WaitGroup
	for g := 0; g < n; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				c.put(fmt.Sprintf("w%d-%d", g, i), fmt.Sprintf("v%d-%d", g, i), 5*time.Second)
			}
		}(g)
	}
	return &wg
}

func (c *client) ackCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.acks)
}

func (c *client) snapshotAcks() map[string]string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[string]string, len(c.acks))
	for k, v := range c.acks {
		out[k] = v
	}
	return out
}

// requireAckedPresent asserts every acknowledged write is readable
// (linearizably) with its acknowledged value.
func (c *client) requireAckedPresent() {
	c.tc.t.Helper()
	for k, v := range c.snapshotAcks() {
		got, code := c.get(k)
		if code != 200 || got != v {
			c.tc.t.Fatalf("acknowledged write lost or wrong: key=%s want=%q got=%q status=%d", k, v, got, code)
		}
	}
}

// requireAckedInState asserts every acknowledged write is in the converged
// data set of every replica.
func (c *client) requireAckedInState(state map[string]string) {
	c.tc.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, v := range c.acks {
		if got, ok := state[k]; !ok || got != v {
			c.tc.t.Fatalf("acknowledged write missing from converged state: key=%s want=%q got=%q present=%v", k, v, got, ok)
		}
	}
}

func ctx() context.Context { return context.Background() }

// syncBuf is a goroutine-safe log sink.
type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }
