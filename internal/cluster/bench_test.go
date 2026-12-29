package cluster

import (
	"fmt"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// startTCP starts n real nodes on loopback TCP with an on-disk Raft log
// (bolt, fsync on every commit), the same configuration the server uses.
func startTCP(b *testing.B, n int) []*Node {
	b.Helper()
	var peers []Peer
	for i := 0; i < n; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			b.Fatal(err)
		}
		addr := l.Addr().String()
		l.Close()
		peers = append(peers, Peer{ID: fmt.Sprintf("n%d", i+1), RaftAddr: addr, HTTPAddr: "http://unused"})
	}
	var nodes []*Node
	for _, p := range peers {
		cfg := Config{ID: p.ID, Peers: peers, DataDir: b.TempDir()}
		fastRaft(&cfg)
		nd, err := New(cfg)
		if err != nil {
			b.Fatal(err)
		}
		nodes = append(nodes, nd)
	}
	b.Cleanup(func() {
		for _, nd := range nodes {
			_ = nd.Close()
		}
	})
	return nodes
}

func leaderOf(b *testing.B, nodes []*Node) *Node {
	b.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		for _, nd := range nodes {
			if nd.IsLeader() && nd.leaderReady.Load() {
				return nd
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	b.Fatal("no leader")
	return nil
}

// BenchmarkReplicatedPut measures committed writes straight through the Node
// API (no HTTP): 1 node vs 3 nodes, all in this process over loopback TCP with
// fsync'd logs. It reports p50/p99 commit latency alongside ns/op.
func BenchmarkReplicatedPut(b *testing.B) {
	for _, n := range []int{1, 3} {
		b.Run(fmt.Sprintf("nodes=%d", n), func(b *testing.B) {
			nodes := startTCP(b, n)
			ldr := leaderOf(b, nodes)
			val := make([]byte, 128)
			var mu sync.Mutex
			var all []time.Duration
			var seq atomic.Int64
			b.SetParallelism(8)
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				var mine []time.Duration
				for pb.Next() {
					k := fmt.Sprintf("k%d", seq.Add(1)%1000)
					t := time.Now()
					if err := ldr.Put(ctx(), k, val, 0); err != nil {
						b.Error(err)
						return
					}
					mine = append(mine, time.Since(t))
				}
				mu.Lock()
				all = append(all, mine...)
				mu.Unlock()
			})
			b.StopTimer()
			if len(all) > 0 {
				sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
				b.ReportMetric(float64(all[len(all)/2].Microseconds())/1000, "p50-ms")
				b.ReportMetric(float64(all[len(all)*99/100].Microseconds())/1000, "p99-ms")
			}
		})
	}
}
