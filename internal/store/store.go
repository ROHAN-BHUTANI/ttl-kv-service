// Package store implements a concurrency-safe in-memory key-value store with
// per-key TTL. Expired keys are removed lazily on read and by a background
// janitor so memory does not grow without bound.
package store

import (
	"context"
	"sync"
	"time"
)

type entry struct {
	value     []byte
	expiresAt time.Time // zero value means "never expires"
}

func (e entry) expired(now time.Time) bool {
	return !e.expiresAt.IsZero() && !now.Before(e.expiresAt)
}

// Store is safe for concurrent use.
type Store struct {
	mu   sync.RWMutex
	data map[string]entry
	now  func() time.Time // injectable clock for tests
}

// New returns an empty Store.
func New() *Store {
	return &Store{data: make(map[string]entry), now: time.Now}
}

// MaxTTL is the longest time-to-live the store will honour (10 years). A
// larger ttl passed to Set is clamped to MaxTTL, so a huge value can neither
// overflow time arithmetic nor be mistaken for "never expires".
const MaxTTL = 10 * 365 * 24 * time.Hour

// Set stores value under key. A ttl <= 0 means the key never expires. A ttl
// above MaxTTL is clamped to MaxTTL.
func (s *Store) Set(key string, value []byte, ttl time.Duration) {
	e := entry{value: append([]byte(nil), value...)}
	if ttl > 0 {
		if ttl > MaxTTL {
			ttl = MaxTTL
		}
		e.expiresAt = s.now().Add(ttl)
	}
	s.mu.Lock()
	s.data[key] = e
	s.mu.Unlock()
}

// Get returns the value and true if the key exists and has not expired.
func (s *Store) Get(key string) ([]byte, bool) {
	s.mu.RLock()
	e, ok := s.data[key]
	s.mu.RUnlock()
	if !ok {
		return nil, false
	}
	now := s.now()
	if e.expired(now) {
		// Remove the stale entry, but only if it is still expired. Another
		// goroutine may have written a fresh value for this key since we
		// released the read lock; deleting unconditionally would destroy it.
		s.deleteIfExpired(key, now)
		return nil, false
	}
	return append([]byte(nil), e.value...), true
}

// deleteIfExpired removes key only if its current entry is expired at now.
// The check and the delete happen under a single write lock, so a concurrent
// Set cannot be lost.
func (s *Store) deleteIfExpired(key string, now time.Time) {
	s.mu.Lock()
	if cur, ok := s.data[key]; ok && cur.expired(now) {
		delete(s.data, key)
	}
	s.mu.Unlock()
}

// Delete removes key and reports whether it was present.
func (s *Store) Delete(key string) bool {
	s.mu.Lock()
	_, ok := s.data[key]
	delete(s.data, key)
	s.mu.Unlock()
	return ok
}

// Len returns the number of stored (possibly not yet swept) entries.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.data)
}

// sweep removes all expired entries and returns how many were removed.
func (s *Store) sweep() int {
	now := s.now()
	removed := 0
	s.mu.Lock()
	for k, e := range s.data {
		if e.expired(now) {
			delete(s.data, k)
			removed++
		}
	}
	s.mu.Unlock()
	return removed
}

// RunJanitor sweeps expired keys every interval until ctx is cancelled.
func (s *Store) RunJanitor(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.sweep()
		}
	}
}

// SetUntil stores value under key with an absolute expiry time; the zero time
// means "never expires". A replicated state machine needs this form: the
// leader fixes the deadline once, so every replica applies the same log entry
// to the same result instead of each adding the ttl to its own clock.
func (s *Store) SetUntil(key string, value []byte, expiresAt time.Time) {
	e := entry{value: append([]byte(nil), value...), expiresAt: expiresAt}
	s.mu.Lock()
	s.data[key] = e
	s.mu.Unlock()
}

// Item is one live key with its absolute expiry, used for snapshots.
type Item struct {
	Key       string    `json:"k"`
	Value     []byte    `json:"v"`
	ExpiresAt time.Time `json:"e"`
}

// Items returns a copy of every unexpired entry.
func (s *Store) Items() []Item {
	now := s.now()
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Item, 0, len(s.data))
	for k, e := range s.data {
		if !e.expired(now) {
			out = append(out, Item{Key: k, Value: append([]byte(nil), e.value...), ExpiresAt: e.expiresAt})
		}
	}
	return out
}

// Replace discards all current entries and loads items.
func (s *Store) Replace(items []Item) {
	m := make(map[string]entry, len(items))
	for _, it := range items {
		m[it.Key] = entry{value: it.Value, expiresAt: it.ExpiresAt}
	}
	s.mu.Lock()
	s.data = m
	s.mu.Unlock()
}
