package store

import (
	"context"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeClock is a clock that can be advanced from any goroutine.
type fakeClock struct{ ns atomic.Int64 }

func newFakeClock(start time.Time) *fakeClock {
	c := &fakeClock{}
	c.ns.Store(start.UnixNano())
	return c
}
func (c *fakeClock) now() time.Time          { return time.Unix(0, c.ns.Load()) }
func (c *fakeClock) advance(d time.Duration) { c.ns.Add(int64(d)) }

// ---------------------------------------------------------------------------
// Regression 1: lost update when Get finds an expired key.
//
// Get used to read the entry under RLock, release it, notice the entry was
// expired, and then call Delete(key). A writer that stored a fresh value in
// between had that fresh value deleted. The race detector cannot see this
// (every access is locked); it is a check-then-act bug.
//
// This is the original deterministic reproduction: the clock hook is invoked
// by Get after it released the read lock, and uses that moment to perform the
// concurrent Set.
// ---------------------------------------------------------------------------
func TestRegressionLostUpdateOnExpiredGet(t *testing.T) {
	now := time.Unix(1000, 0)
	s := New()
	s.now = func() time.Time { return now }
	s.Set("k", []byte("old"), time.Second) // expires at 1001
	now = now.Add(2 * time.Second)         // old value is now expired

	// When Get evaluates expiry (after RUnlock), another writer sneaks in.
	s.now = func() time.Time {
		s.mu.Lock()
		s.data["k"] = entry{value: []byte("fresh"), expiresAt: now.Add(time.Hour)}
		s.mu.Unlock()
		s.now = func() time.Time { return now }
		return now
	}

	if _, ok := s.Get("k"); ok {
		t.Fatal("expired value must not be returned")
	}
	if v, ok := s.Get("k"); !ok || string(v) != "fresh" {
		t.Fatalf("LOST UPDATE: fresh value was deleted by stale expiry cleanup (ok=%v v=%q)", ok, v)
	}
}

// ---------------------------------------------------------------------------
// Regression 2: a huge TTL must not wrap around into "never expires".
//
// The HTTP layer used to compute time.Duration(secs)*time.Second, which
// overflows for secs > ~9.2e9 and produced a negative duration that Set treats
// as "never expires". The API now rejects such values (see the api package
// tests); the store additionally clamps anything above MaxTTL.
// ---------------------------------------------------------------------------
func TestRegressionHugeTTLIsClampedNotNeverExpires(t *testing.T) {
	now := time.Unix(1000, 0)
	s := New()
	s.now = func() time.Time { return now }

	s.Set("k", []byte("v"), time.Duration(math.MaxInt64))

	s.mu.RLock()
	e := s.data["k"]
	s.mu.RUnlock()
	if e.expiresAt.IsZero() {
		t.Fatal("huge ttl must not be treated as never-expires")
	}
	if want := now.Add(MaxTTL); !e.expiresAt.Equal(want) {
		t.Fatalf("expiresAt=%v, want clamp to now+MaxTTL=%v", e.expiresAt, want)
	}
}

// ---------------------------------------------------------------------------
// Extreme TTL values.
// ---------------------------------------------------------------------------
func TestTTLBoundaries(t *testing.T) {
	cases := []struct {
		name      string
		ttl       time.Duration
		neverExp  bool          // expect no expiry
		wantAfter time.Duration // expected expiry offset from now when it does expire
	}{
		{"zero means never", 0, true, 0},
		{"negative means never", -time.Second, true, 0},
		{"most negative means never", time.Duration(math.MinInt64), true, 0},
		{"one nanosecond", time.Nanosecond, false, time.Nanosecond},
		{"one second", time.Second, false, time.Second},
		{"exactly MaxTTL", MaxTTL, false, MaxTTL},
		{"MaxTTL plus one clamps", MaxTTL + 1, false, MaxTTL},
		{"MaxInt64 clamps", time.Duration(math.MaxInt64), false, MaxTTL},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clock := newFakeClock(time.Unix(1_000_000, 0))
			s := New()
			s.now = clock.now
			s.Set("k", []byte("v"), tc.ttl)

			if tc.neverExp {
				clock.advance(MaxTTL * 2)
				if _, ok := s.Get("k"); !ok {
					t.Fatal("key without ttl must never expire")
				}
				return
			}
			clock.advance(tc.wantAfter - 1)
			if _, ok := s.Get("k"); !ok && tc.wantAfter > 1 {
				t.Fatalf("key expired too early (before %v)", tc.wantAfter)
			}
			clock.advance(1)
			if _, ok := s.Get("k"); ok {
				t.Fatalf("key still alive at %v", tc.wantAfter)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Expired-key cleanup.
// ---------------------------------------------------------------------------
func TestDeleteIfExpiredKeepsLiveEntry(t *testing.T) {
	clock := newFakeClock(time.Unix(0, 0))
	s := New()
	s.now = clock.now
	s.Set("live", []byte("v"), time.Hour)
	s.Set("dead", []byte("v"), time.Second)
	clock.advance(2 * time.Second)

	s.deleteIfExpired("live", clock.now())
	s.deleteIfExpired("dead", clock.now())
	s.deleteIfExpired("missing", clock.now()) // must not panic

	if _, ok := s.Get("live"); !ok {
		t.Fatal("live key must survive deleteIfExpired")
	}
	if s.Len() != 1 {
		t.Fatalf("len=%d, want 1 (dead key removed)", s.Len())
	}
}

func TestExpiredGetRemovesOnlyThatKey(t *testing.T) {
	clock := newFakeClock(time.Unix(0, 0))
	s := New()
	s.now = clock.now
	s.Set("a", []byte("1"), time.Second)
	s.Set("b", []byte("2"), time.Hour)
	clock.advance(2 * time.Second)

	if _, ok := s.Get("a"); ok {
		t.Fatal("a should be expired")
	}
	if s.Len() != 1 {
		t.Fatalf("len=%d, want 1", s.Len())
	}
	if v, ok := s.Get("b"); !ok || string(v) != "2" {
		t.Fatalf("b must be untouched, got %q,%v", v, ok)
	}
}

func TestRunJanitorRemovesExpiredAndStopsOnCancel(t *testing.T) {
	clock := newFakeClock(time.Unix(0, 0))
	s := New()
	s.now = clock.now
	s.Set("short", []byte("x"), time.Second)
	s.Set("long", []byte("y"), time.Hour)
	clock.advance(2 * time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.RunJanitor(ctx, 5*time.Millisecond); close(done) }()

	// Inspect the map directly: calling Get("short") would remove it lazily and
	// hide whether the janitor did the work.
	has := func(key string) bool {
		s.mu.RLock()
		defer s.mu.RUnlock()
		_, ok := s.data[key]
		return ok
	}
	deadline := time.Now().Add(2 * time.Second)
	for has("short") {
		if time.Now().After(deadline) {
			t.Fatal("janitor did not remove the expired key \"short\"")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !has("long") {
		t.Fatal("janitor must keep the unexpired key \"long\"")
	}
	if s.Len() != 1 {
		t.Fatalf("len=%d, want exactly 1 (only \"long\" left)", s.Len())
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("RunJanitor did not return after context cancel")
	}
}

// ---------------------------------------------------------------------------
// Concurrency stress tests. These assert invariants, not just "no crash".
// ---------------------------------------------------------------------------

// Readers hammer a key whose previous value has just expired while a writer
// replaces it. A value written after expiry must never be removed by a stale
// cleanup. With the old Get this fails within a few thousand iterations.
func TestConcurrentExpiredCleanupNeverLosesFreshWrite(t *testing.T) {
	clock := newFakeClock(time.Unix(1_000_000, 0))
	s := New()
	s.now = clock.now

	var stop atomic.Bool
	var wg sync.WaitGroup
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				s.Get("k")
			}
		}()
	}

	const iterations = 20000
	for i := 0; i < iterations; i++ {
		s.Set("k", []byte("old"), time.Second)
		clock.advance(2 * time.Second) // "old" is now expired; readers will try to clean it
		s.Set("k", []byte("new"), time.Hour)
		if v, ok := s.Get("k"); !ok || string(v) != "new" {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("iteration %d: fresh value lost (ok=%v v=%q)", i, ok, v)
		}
	}
	stop.Store(true)
	wg.Wait()
}

// The janitor sweep running concurrently with writers must never drop a value
// that was just written with a long TTL.
func TestConcurrentSweepDoesNotDropFreshKeys(t *testing.T) {
	clock := newFakeClock(time.Unix(1_000_000, 0))
	s := New()
	s.now = clock.now

	var stop atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for !stop.Load() {
			s.sweep()
		}
	}()

	for i := 0; i < 5000; i++ {
		k := fmt.Sprintf("k%d", i%50)
		s.Set(k, []byte("v"), time.Hour)
		if _, ok := s.Get(k); !ok {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("iteration %d: key %s dropped by concurrent sweep", i, k)
		}
		clock.advance(time.Millisecond)
	}
	stop.Store(true)
	wg.Wait()
}

// Many goroutines read and write overlapping and private keys. Each goroutine
// must always read back its own latest write to its private keys, and shared
// keys must only ever hold a value some goroutine actually wrote.
func TestConcurrentReadersWritersInvariants(t *testing.T) {
	s := New()
	const goroutines = 8
	const rounds = 2000

	var wg sync.WaitGroup
	errs := make(chan string, goroutines)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			own := fmt.Sprintf("own-%d", g)
			for i := 0; i < rounds; i++ {
				want := fmt.Sprintf("g%d-%d", g, i)
				s.Set(own, []byte(want), time.Minute)
				if v, ok := s.Get(own); !ok || string(v) != want {
					errs <- fmt.Sprintf("goroutine %d round %d: read back %q,%v want %q", g, i, v, ok, want)
					return
				}
				shared := fmt.Sprintf("shared-%d", i%10)
				s.Set(shared, []byte(fmt.Sprintf("g%d", g)), time.Minute)
				if v, ok := s.Get(shared); ok && (len(v) < 2 || v[0] != 'g') {
					errs <- fmt.Sprintf("shared key held a value nobody wrote: %q", v)
					return
				}
				if i%9 == 0 {
					s.Delete(shared)
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatal(e)
	}
}
