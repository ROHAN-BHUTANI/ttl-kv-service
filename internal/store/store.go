// Package store implements a concurrency-safe in-memory key-value store with
// per-key TTL. Expired keys are removed lazily on read and by a background
// janitor so memory does not grow without bound.
package store

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/ROHAN-BHUTANI/ttl-kv-service/internal/wal"
)

type entry struct {
	value     []byte
	expiresAt time.Time // zero value means "never expires"
}

func (e entry) expired(now time.Time) bool {
	return !e.expiresAt.IsZero() && !now.Before(e.expiresAt)
}

// ErrKeyTooLarge is returned by Set when the store has a log and the key is longer
// than the log can record (see MaxKeyBytes). Nothing is changed or written.
var ErrKeyTooLarge = errors.New("store: key too large for the log")

// Log receives a record of every mutation before the mutation is applied.
// *wal.Writer satisfies it.
type Log interface {
	Append(wal.Record) error
}

// Store is safe for concurrent use.
//
// A Store created with New is purely in memory. A Store created with
// NewWithLog records every Set and Delete in a Log, with this ordering:
//
//  1. the record is appended to the log;
//  2. only if that succeeded, the change is applied to memory;
//  3. only then does Set or Delete return nil.
//
// A mutation whose append fails is therefore never applied and never
// acknowledged, and its error is returned to the caller. (After a failed append
// the record may still be in the log; see wal.Writer. An unacknowledged write
// can reappear after a restart.) Mutations are serialised so the order of
// records in the log equals the order in which they take effect in memory.
// Reads do not wait for the log: they only take the memory lock, which is held
// just for the in-memory step, never while the log is being written or synced.
//
// Removing an expired key (lazily on read, or by the janitor) is not logged,
// because a key's expiry is an absolute time stored with its Set record.
type Store struct {
	mu   sync.RWMutex // guards data
	data map[string]entry
	now  func() time.Time // injectable clock for tests

	log Log        // nil: persistence disabled
	wmu sync.Mutex // serialises mutations when log != nil (log order == apply order)

	// Set by Open.
	rec       Recovery
	p         *persist // the on-disk log; nil unless created by Open
	closeOnce sync.Once
	closeErr  error
}

// New returns an empty in-memory Store with no log.
func New() *Store {
	return &Store{data: make(map[string]entry), now: time.Now}
}

// NewWithLog returns an empty Store that records every mutation in l before
// applying it. It does not read anything from l: restoring state from an
// existing log is a separate step.
func NewWithLog(l Log) *Store {
	s := New()
	s.log = l
	return s
}

// MaxKeyBytes is the longest key Set accepts, or 0 if there is no limit. A store
// without a log has none; a store with a log is limited to what the log format
// can hold (wal.MaxKeyBytes), so callers can validate against the real limit.
func (s *Store) MaxKeyBytes() int {
	if s.log == nil {
		return 0
	}
	return wal.MaxKeyBytes
}

// MaxTTL is the longest time-to-live the store will honour (10 years). A
// larger ttl passed to Set is clamped to MaxTTL, so a huge value can neither
// overflow time arithmetic nor be mistaken for "never expires".
const MaxTTL = 10 * 365 * 24 * time.Hour

// Set stores value under key. A ttl <= 0 means the key never expires. A ttl
// above MaxTTL is clamped to MaxTTL.
//
// It returns an error only when the store has a log and either the key exceeds
// MaxKeyBytes (ErrKeyTooLarge) or the log refused the record; in both cases
// nothing was changed. A store without a log never fails.
func (s *Store) Set(key string, value []byte, ttl time.Duration) error {
	if lim := s.MaxKeyBytes(); lim > 0 && len(key) > lim {
		return fmt.Errorf("%w: %d bytes, maximum %d", ErrKeyTooLarge, len(key), lim)
	}
	e := entry{value: append([]byte(nil), value...)}
	if ttl > 0 {
		if ttl > MaxTTL {
			ttl = MaxTTL
		}
		e.expiresAt = s.now().Add(ttl)
	}
	if s.log == nil {
		s.mu.Lock()
		s.data[key] = e
		s.mu.Unlock()
		return nil
	}

	s.wmu.Lock()
	defer s.wmu.Unlock()
	rec := wal.Record{Op: wal.OpSet, Key: key, Value: e.value}
	if !e.expiresAt.IsZero() {
		rec.ExpiresAt = e.expiresAt.UnixNano()
	}
	if err := s.log.Append(rec); err != nil { // 1. log
		return fmt.Errorf("store: set %q not applied: %w", key, err)
	}
	s.mu.Lock() // 2. apply
	s.data[key] = e
	s.mu.Unlock()
	return nil // 3. acknowledge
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

// Delete removes key and reports whether it was present. Like Set, it returns
// an error only when the store has a log that refused the record, in which case
// nothing was removed. Deleting a key that is not present writes no log record.
func (s *Store) Delete(key string) (bool, error) {
	if s.log == nil {
		s.mu.Lock()
		_, ok := s.data[key]
		delete(s.data, key)
		s.mu.Unlock()
		return ok, nil
	}

	s.wmu.Lock()
	defer s.wmu.Unlock()
	s.mu.RLock()
	_, ok := s.data[key]
	s.mu.RUnlock()
	if !ok {
		return false, nil
	}
	if err := s.log.Append(wal.Record{Op: wal.OpDelete, Key: key}); err != nil { // 1. log
		return false, fmt.Errorf("store: delete %q not applied: %w", key, err)
	}
	s.mu.Lock() // 2. apply
	delete(s.data, key)
	s.mu.Unlock()
	return true, nil // 3. acknowledge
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
