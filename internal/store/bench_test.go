package store

// Benchmarks of the persistent store. Run them, repeated, with:
//
//	go test ./internal/store -run '^$' -bench . -benchtime 2s -count 8
//
// and summarise the repeats (mean, spread) rather than trusting one run: the
// results depend heavily on the disk and the operating system. See the README
// section "Performance" for how to read them.

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ROHAN-BHUTANI/ttl-kv-service/internal/wal"
)

const (
	benchKeys        = 200 // overwritten round-robin: a small, steady live set
	benchValueBytes  = 128
	benchSyncPeriod  = 10 * time.Millisecond
	benchCompactTick = 5 * time.Millisecond
)

// compaction levels used by BenchmarkSet: off, an aggressive 64 KiB threshold
// (a compaction every few hundred writes, to expose the cost), and 4 MiB (one
// every ~25,000 writes at this record size, closer to a real configuration).
var benchLevels = []struct {
	name string
	at   int64
}{{"off", 0}, {"64KiB", 64 << 10}, {"4MiB", 4 << 20}}

// benchStore opens a persistent store in a fresh directory. With compactAt > 0, a
// background compactor with that threshold runs for the life of the benchmark;
// the returned counter is the number of compactions that completed.
func benchStore(b *testing.B, policy wal.SyncPolicy, compactAt int64) (*Store, *atomic.Int64) {
	b.Helper()
	opts := Options{Dir: b.TempDir(), Policy: policy}
	if policy == wal.SyncInterval {
		opts.Interval = benchSyncPeriod
	}
	opts.CompactBytes = compactAt
	s, err := Open(opts)
	if err != nil {
		b.Fatal(err)
	}
	compactions := new(atomic.Int64)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	if compactAt > 0 {
		go func() {
			defer close(done)
			s.RunCompactor(ctx, benchCompactTick, func(_ CompactionResult, err error) {
				if err != nil {
					b.Error(err)
					return
				}
				compactions.Add(1)
			})
		}()
	} else {
		close(done)
	}
	b.Cleanup(func() {
		cancel()
		<-done
		if err := s.Close(); err != nil {
			b.Error(err)
		}
	})
	return s, compactions
}

// percentile returns the p-th percentile (0..1) of sorted.
func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	return sorted[min(len(sorted)-1, int(p*float64(len(sorted))))]
}

// runSets performs b.N Set calls spread over workers goroutines and reports
// throughput and the latency distribution of the individual calls. Timing each
// call costs a few tens of nanoseconds, which matters only for the none policy.
func runSets(b *testing.B, s *Store, workers int, compactions *atomic.Int64) {
	keys := make([]string, benchKeys)
	for i := range keys {
		keys[i] = fmt.Sprintf("bench-key-%04d", i)
	}
	val := bytes.Repeat([]byte("v"), benchValueBytes)

	lat := make([][]time.Duration, workers)
	var wg sync.WaitGroup
	var next atomic.Int64
	b.ReportAllocs()
	b.ResetTimer()
	start := time.Now()
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			mine := make([]time.Duration, 0, b.N/workers+1)
			for {
				i := int(next.Add(1)) - 1
				if i >= b.N {
					break
				}
				t0 := benchNow()
				if err := s.Set(keys[i%benchKeys], val, 0); err != nil {
					b.Error(err)
					return
				}
				mine = append(mine, benchSince(t0))
			}
			lat[w] = mine
		}(w)
	}
	wg.Wait()
	elapsed := time.Since(start)
	b.StopTimer()

	var all []time.Duration
	for _, l := range lat {
		all = append(all, l...)
	}
	slices.Sort(all)
	us := func(d time.Duration) float64 { return float64(d) / float64(time.Microsecond) }
	b.ReportMetric(float64(len(all))/elapsed.Seconds(), "sets/s")
	b.ReportMetric(us(percentile(all, 0.50)), "p50-µs")
	b.ReportMetric(us(percentile(all, 0.99)), "p99-µs")
	if len(all) > 0 {
		b.ReportMetric(us(all[len(all)-1]), "max-µs")
	}
	b.ReportMetric(float64(compactions.Load()), "compactions")
}

// BenchmarkSet measures Set under each sync policy, with and without background
// compaction, from one goroutine and from eight. Under the always policy the
// eight-goroutine case shows whether concurrent writers gain anything (they do
// not: there is no group commit).
func BenchmarkSet(b *testing.B) {
	policies := []wal.SyncPolicy{wal.SyncAlways, wal.SyncInterval, wal.SyncNone}
	for _, policy := range policies {
		for _, level := range benchLevels {
			for _, workers := range []int{1, 8} {
				name := fmt.Sprintf("%s/compaction=%s/writers=%d", policy, level.name, workers)
				b.Run(name, func(b *testing.B) {
					s, compactions := benchStore(b, policy, level.at)
					runSets(b, s, workers, compactions)
				})
			}
		}
	}
}

// BenchmarkCompact measures one compaction, which is also how long writers are
// blocked, by amount of live data.
func BenchmarkCompact(b *testing.B) {
	for _, n := range []int{10_000, 100_000} {
		b.Run(fmt.Sprintf("keys=%d", n), func(b *testing.B) {
			s, err := Open(Options{Dir: b.TempDir(), Policy: wal.SyncNone})
			if err != nil {
				b.Fatal(err)
			}
			defer s.Close()
			val := bytes.Repeat([]byte("v"), benchValueBytes)
			for i := 0; i < n; i++ {
				if err := s.Set(fmt.Sprintf("key-%08d", i), val, 0); err != nil {
					b.Fatal(err)
				}
			}
			var res CompactionResult
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if res, err = s.Compact(); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(res.BytesAfter)/(1<<20), "MiB-live")
		})
	}
}
