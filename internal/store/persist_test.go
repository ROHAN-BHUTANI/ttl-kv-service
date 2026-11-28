package store

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ROHAN-BHUTANI/ttl-kv-service/internal/wal"
)

// ---------------------------------------------------------------------------
// test doubles
// ---------------------------------------------------------------------------

var errLogDown = errors.New("log is down")

// recLog is a Log that records what it is given. hook runs at the start of
// Append, before the record is stored, outside the lock (so it may block or
// call back into the store). If fail is set Append refuses the record. Like the
// real writer it rejects records the codec cannot encode.
type recLog struct {
	mu   sync.Mutex
	recs []wal.Record
	fail error
	hook func(wal.Record)

	// Overlap detection: how many Append calls were in flight at once.
	inFlight, maxInFlight int
	yield                 bool // give other goroutines a chance to run inside Append
}

func (l *recLog) Append(r wal.Record) error {
	l.mu.Lock()
	l.inFlight++
	if l.inFlight > l.maxInFlight {
		l.maxInFlight = l.inFlight
	}
	yield := l.yield
	l.mu.Unlock()
	defer func() {
		l.mu.Lock()
		l.inFlight--
		l.mu.Unlock()
	}()

	if l.hook != nil {
		l.hook(r)
	}
	if yield {
		runtime.Gosched() // widen the window in which another writer could overtake this one
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.fail != nil {
		return l.fail
	}
	if _, err := wal.Append(nil, r); err != nil {
		return err
	}
	l.recs = append(l.recs, wal.Record{Op: r.Op, Key: r.Key, ExpiresAt: r.ExpiresAt, Value: append([]byte(nil), r.Value...)})
	return nil
}

func (l *recLog) records() []wal.Record {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]wal.Record(nil), l.recs...)
}

func (l *recLog) setFail(err error) {
	l.mu.Lock()
	l.fail = err
	l.mu.Unlock()
}

func sameRec(a, b wal.Record) bool {
	return a.Op == b.Op && a.Key == b.Key && a.ExpiresAt == b.ExpiresAt && bytes.Equal(a.Value, b.Value)
}

func mustSet(t *testing.T, s *Store, key, val string, ttl time.Duration) {
	t.Helper()
	if err := s.Set(key, []byte(val), ttl); err != nil {
		t.Fatalf("Set(%q): %v", key, err)
	}
}

func mustGet(t *testing.T, s *Store, key, want string) {
	t.Helper()
	if v, ok := s.Get(key); !ok || string(v) != want {
		t.Fatalf("Get(%q) = %q,%v; want %q", key, v, ok, want)
	}
}

func mustMiss(t *testing.T, s *Store, key string) {
	t.Helper()
	if v, ok := s.Get(key); ok {
		t.Fatalf("Get(%q) = %q; want a miss", key, v)
	}
}

func within(t *testing.T, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { fn(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second): // failure path only
		t.Fatalf("timed out: %s", what)
	}
}

// ---------------------------------------------------------------------------
// without a log: behaviour is unchanged
// ---------------------------------------------------------------------------

func TestWithoutLogMutationsNeverFail(t *testing.T) {
	s := New()
	if err := s.Set("k", []byte("v"), time.Minute); err != nil {
		t.Fatalf("Set = %v", err)
	}
	if ok, err := s.Delete("k"); !ok || err != nil {
		t.Fatalf("Delete existing = %v,%v", ok, err)
	}
	if ok, err := s.Delete("k"); ok || err != nil {
		t.Fatalf("Delete missing = %v,%v", ok, err)
	}
}

// ---------------------------------------------------------------------------
// ordering: log, then apply, then acknowledge
// ---------------------------------------------------------------------------

func TestSetAppendsToTheLogBeforeChangingMemory(t *testing.T) {
	l := &recLog{}
	s := NewWithLog(l)
	mustSet(t, s, "existing", "old", 0)

	var seenDuringAppend string
	var presentDuringAppend bool
	l.hook = func(r wal.Record) {
		switch r.Key {
		case "existing":
			v, _ := s.Get("existing")
			seenDuringAppend = string(v)
		case "fresh":
			_, presentDuringAppend = s.Get("fresh")
		}
	}
	mustSet(t, s, "existing", "new", 0)
	mustSet(t, s, "fresh", "v", 0)

	if seenDuringAppend != "old" {
		t.Fatalf("memory held %q while the record was being appended; the old value must still be visible until the append succeeds", seenDuringAppend)
	}
	if presentDuringAppend {
		t.Fatal("a new key was visible in memory before its record was appended")
	}
	mustGet(t, s, "existing", "new") // applied before Set returned
	mustGet(t, s, "fresh", "v")
}

func TestDeleteAppendsToTheLogBeforeChangingMemory(t *testing.T) {
	l := &recLog{}
	s := NewWithLog(l)
	mustSet(t, s, "k", "v", 0)

	var presentDuringAppend bool
	l.hook = func(r wal.Record) {
		if r.Op == wal.OpDelete {
			_, presentDuringAppend = s.Get("k")
		}
	}
	if ok, err := s.Delete("k"); !ok || err != nil {
		t.Fatalf("Delete = %v,%v", ok, err)
	}
	if !presentDuringAppend {
		t.Fatal("the key was already gone from memory while its delete record was being appended")
	}
	mustMiss(t, s, "k") // applied before Delete returned
}

func TestRecordsMatchTheMutationsInOrder(t *testing.T) {
	base := time.Unix(1_700_000_000, 0)
	l := &recLog{}
	s := NewWithLog(l)
	s.now = func() time.Time { return base }

	mustSet(t, s, "a", "1", 0)
	mustSet(t, s, "b", "2", time.Hour)
	mustSet(t, s, "c", "3", 2*MaxTTL) // clamped
	mustSet(t, s, "empty", "", 0)
	if ok, err := s.Delete("a"); !ok || err != nil {
		t.Fatalf("Delete a = %v,%v", ok, err)
	}
	if ok, err := s.Delete("never-existed"); ok || err != nil {
		t.Fatalf("Delete of a missing key = %v,%v", ok, err)
	}

	want := []wal.Record{
		{Op: wal.OpSet, Key: "a", ExpiresAt: 0, Value: []byte("1")},
		{Op: wal.OpSet, Key: "b", ExpiresAt: base.Add(time.Hour).UnixNano(), Value: []byte("2")},
		{Op: wal.OpSet, Key: "c", ExpiresAt: base.Add(MaxTTL).UnixNano(), Value: []byte("3")},
		{Op: wal.OpSet, Key: "empty", ExpiresAt: 0, Value: []byte{}},
		{Op: wal.OpDelete, Key: "a"},
	}
	got := l.records()
	if len(got) != len(want) {
		t.Fatalf("log holds %d records, want %d (deleting a missing key must not log): %+v", len(got), len(want), got)
	}
	for i := range want {
		if !sameRec(got[i], want[i]) {
			t.Fatalf("record %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}

// Removing an expired key is not a logged event: the expiry time travels with
// the Set record, so replay can decide for itself.
func TestExpiryRemovalIsNotLogged(t *testing.T) {
	clock := newFakeClock(time.Unix(1_000_000, 0))
	l := &recLog{}
	s := NewWithLog(l)
	s.now = clock.now

	mustSet(t, s, "lazy", "v", time.Second)
	mustSet(t, s, "swept", "v", time.Second)
	clock.advance(2 * time.Second)

	mustMiss(t, s, "lazy") // lazy removal on read
	if n := s.sweep(); n != 1 {
		t.Fatalf("sweep removed %d, want 1", n)
	}
	if got := l.records(); len(got) != 2 {
		t.Fatalf("log holds %d records, want only the 2 Set records: %+v", len(got), got)
	}
}

// ---------------------------------------------------------------------------
// a failed append is never applied and never acknowledged
// ---------------------------------------------------------------------------

func TestFailedAppendIsNeitherAppliedNorAcknowledged(t *testing.T) {
	l := &recLog{}
	s := NewWithLog(l)
	mustSet(t, s, "keep", "original", 0)
	before := len(l.records())
	l.setFail(errLogDown)

	if err := s.Set("brand-new", []byte("v"), 0); !errors.Is(err, errLogDown) {
		t.Fatalf("Set of a new key = %v, want the log error", err)
	}
	if err := s.Set("brand-new-ttl", []byte("v"), time.Hour); !errors.Is(err, errLogDown) {
		t.Fatalf("Set with ttl = %v, want the log error", err)
	}
	if err := s.Set("keep", []byte("overwritten"), 0); !errors.Is(err, errLogDown) {
		t.Fatalf("overwrite = %v, want the log error", err)
	}
	if ok, err := s.Delete("keep"); ok || !errors.Is(err, errLogDown) {
		t.Fatalf("Delete = %v,%v; want false and the log error (the key was not deleted)", ok, err)
	}

	mustMiss(t, s, "brand-new")
	mustMiss(t, s, "brand-new-ttl")
	mustGet(t, s, "keep", "original")
	if s.Len() != 1 {
		t.Fatalf("Len = %d, want 1: failed mutations must leave memory untouched", s.Len())
	}
	if len(l.records()) != before {
		t.Fatal("the failing log should not have recorded anything")
	}
}

func TestStoreRecoversUseAfterTransientLogFailure(t *testing.T) {
	// The store itself keeps no failure state: it simply reports what the log
	// says. (The real writer makes its failures permanent; see below.)
	l := &recLog{}
	s := NewWithLog(l)
	l.setFail(errLogDown)
	if err := s.Set("k", []byte("v"), 0); err == nil {
		t.Fatal("expected a failure")
	}
	l.setFail(nil)
	mustSet(t, s, "k", "v", 0)
	mustGet(t, s, "k", "v")
}

// ---------------------------------------------------------------------------
// concurrency
// ---------------------------------------------------------------------------

// The invariant that makes a log replayable: the order of records in the log is
// the order in which the changes took effect in memory. Replaying the log from
// the start must reproduce the final in-memory state exactly.
func TestLogOrderEqualsApplyOrderUnderConcurrency(t *testing.T) {
	l := &recLog{yield: true}
	s := NewWithLog(l)
	const goroutines, ops, keys = 8, 400, 12

	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(g) + 1))
			for i := 0; i < ops; i++ {
				k := fmt.Sprintf("k%d", r.Intn(keys))
				switch n := r.Intn(10); {
				case n < 6:
					if err := s.Set(k, []byte(fmt.Sprintf("g%d-%d", g, i)), 0); err != nil {
						t.Errorf("Set: %v", err)
						return
					}
				case n < 8:
					if _, err := s.Delete(k); err != nil {
						t.Errorf("Delete: %v", err)
						return
					}
				default:
					s.Get(k)
				}
			}
		}(g)
	}
	wg.Wait()

	replay := map[string]string{}
	for _, r := range l.records() {
		switch r.Op {
		case wal.OpSet:
			replay[r.Key] = string(r.Value)
		case wal.OpDelete:
			delete(replay, r.Key)
		}
	}
	for i := 0; i < keys; i++ {
		k := fmt.Sprintf("k%d", i)
		got, ok := s.Get(k)
		want, wantOK := replay[k]
		if ok != wantOK || (ok && string(got) != want) {
			t.Fatalf("key %s: memory has %q,%v but replaying the log gives %q,%v", k, got, ok, want, wantOK)
		}
	}
}

// Mutations must reach the log one at a time. If two Appends were ever in
// flight together, a writer could be overtaken between "logged" and "applied"
// and the log order would stop matching the memory order.
func TestMutationsReachTheLogOneAtATime(t *testing.T) {
	l := &recLog{yield: true}
	s := NewWithLog(l)

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				k := fmt.Sprintf("k%d", i%5)
				if i%4 == 3 {
					s.Delete(k)
				} else {
					s.Set(k, []byte(fmt.Sprintf("%d-%d", g, i)), 0)
				}
			}
		}(g)
	}
	wg.Wait()

	l.mu.Lock()
	defer l.mu.Unlock()
	if l.maxInFlight != 1 {
		t.Fatalf("up to %d appends were in flight at once, want exactly 1", l.maxInFlight)
	}
}

// Reads must stay available while a (slow) log append is in progress.
func TestReadsAreNotBlockedWhileTheLogIsBeingWritten(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	l := &recLog{}
	s := NewWithLog(l)
	mustSet(t, s, "k", "old", 0)

	l.hook = func(r wal.Record) {
		if string(r.Value) == "new" {
			close(entered)
			<-release // the append is now "stuck in fsync"
		}
	}
	result := make(chan error, 1)
	go func() { result <- s.Set("k", []byte("new"), 0) }()
	<-entered

	within(t, "reads while an append is in progress", func() {
		mustGet(t, s, "k", "old")
		mustMiss(t, s, "absent")
		if s.Len() != 1 {
			t.Errorf("Len = %d", s.Len())
		}
	})
	close(release)
	within(t, "the Set to finish", func() {
		if err := <-result; err != nil {
			t.Errorf("Set = %v", err)
		}
	})
	mustGet(t, s, "k", "new")
}

// ---------------------------------------------------------------------------
// with the real wal.Writer
// ---------------------------------------------------------------------------

type memFile struct {
	mu        sync.Mutex
	buf       bytes.Buffer
	failWrite bool
	writes    int
}

func (f *memFile) Write(p []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.writes++
	if f.failWrite {
		return 0, errors.New("disk full")
	}
	return f.buf.Write(p)
}
func (f *memFile) Sync() error  { return nil }
func (f *memFile) Close() error { return nil }

func (f *memFile) bytes() []byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]byte(nil), f.buf.Bytes()...)
}

func decodeLog(t *testing.T, data []byte) []wal.Record {
	t.Helper()
	r := bytes.NewReader(data)
	if err := wal.ReadHeader(r); err != nil {
		t.Fatalf("header: %v", err)
	}
	var out []wal.Record
	for {
		rec, _, err := wal.Decode(r)
		if err == io.EOF {
			return out
		}
		if err != nil {
			t.Fatalf("decode after %d records: %v", len(out), err)
		}
		out = append(out, rec)
	}
}

func newRealStore(t *testing.T) (*Store, *memFile, *wal.Writer) {
	t.Helper()
	f := &memFile{}
	w, err := wal.NewWriter(f, wal.Options{Policy: wal.SyncAlways, WriteHeader: true})
	if err != nil {
		t.Fatal(err)
	}
	return NewWithLog(w), f, w
}

func TestStoreWithRealWriterProducesADecodableLog(t *testing.T) {
	s, f, w := newRealStore(t)
	mustSet(t, s, "a", "1", 0)
	mustSet(t, s, "b", "2", time.Hour)
	if ok, err := s.Delete("a"); !ok || err != nil {
		t.Fatalf("Delete = %v,%v", ok, err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	got := decodeLog(t, f.bytes())
	if len(got) != 3 || got[0].Op != wal.OpSet || got[0].Key != "a" ||
		got[1].Op != wal.OpSet || got[1].Key != "b" || got[1].ExpiresAt == 0 ||
		got[2].Op != wal.OpDelete || got[2].Key != "a" {
		t.Fatalf("unexpected log contents: %+v", got)
	}
}

func TestRealWriterFailureStopsMutationsButNotReads(t *testing.T) {
	s, f, w := newRealStore(t)
	defer w.Close()
	mustSet(t, s, "k", "v1", 0)

	f.mu.Lock()
	f.failWrite = true
	f.mu.Unlock()

	err := s.Set("k", []byte("v2"), 0)
	if !errors.Is(err, wal.ErrFailed) {
		t.Fatalf("Set after a write failure = %v, want wal.ErrFailed", err)
	}
	mustGet(t, s, "k", "v1") // not applied
	if ok, derr := s.Delete("k"); ok || !errors.Is(derr, wal.ErrFailed) {
		t.Fatalf("Delete = %v,%v; want false and wal.ErrFailed", ok, derr)
	}
	mustGet(t, s, "k", "v1") // still served from memory

	// The failure is permanent: even if the disk recovers, the writer refuses.
	f.mu.Lock()
	f.failWrite = false
	writesBefore := f.writes
	f.mu.Unlock()
	if err := s.Set("other", []byte("x"), 0); !errors.Is(err, wal.ErrFailed) {
		t.Fatalf("Set after the writer failed = %v, want wal.ErrFailed", err)
	}
	mustMiss(t, s, "other")
	f.mu.Lock()
	if f.writes != writesBefore {
		t.Fatalf("file was written %d more times after the writer failed", f.writes-writesBefore)
	}
	f.mu.Unlock()
}

// An over-long key cannot be encoded. The mutation is refused, nothing changes,
// and the writer is not failed (nothing was written), so later writes work.
func TestUnencodableRecordIsRefusedAndStoreStaysUsable(t *testing.T) {
	s, f, w := newRealStore(t)
	defer w.Close()
	longKey := strings.Repeat("k", wal.MaxKeyBytes+1)

	if err := s.Set(longKey, []byte("v"), 0); !errors.Is(err, wal.ErrInvalidRecord) {
		t.Fatalf("Set with an over-long key = %v, want wal.ErrInvalidRecord", err)
	}
	mustMiss(t, s, longKey)
	if s.Len() != 0 {
		t.Fatalf("Len = %d, want 0", s.Len())
	}
	mustSet(t, s, "ok", "v", 0)
	mustGet(t, s, "ok", "v")
	if got := decodeLog(t, f.bytes()); len(got) != 1 || got[0].Key != "ok" {
		t.Fatalf("log should contain only the valid record, got %+v", got)
	}
}

// ---------------------------------------------------------------------------
// LogFailure
// ---------------------------------------------------------------------------

func TestLogFailureIsNilWithoutALogAndWithAnyLogThatDoesNotReportFailures(t *testing.T) {
	if err := New().LogFailure(); err != nil {
		t.Fatalf("in-memory store: %v", err)
	}
	l := &recLog{}
	s := NewWithLog(l)
	l.setFail(errLogDown) // Append fails, but recLog has no Err method to report it
	s.Set("k", []byte("v"), 0)
	if err := s.LogFailure(); err != nil {
		t.Fatalf("a log without Err must not report a failure: %v", err)
	}
}

func TestLogFailureReportsAPermanentWriterFailure(t *testing.T) {
	s, f, w := newRealStore(t)
	defer w.Close()
	if err := s.LogFailure(); err != nil {
		t.Fatalf("healthy store: %v", err)
	}
	mustSet(t, s, "k", "v1", 0)

	f.mu.Lock()
	f.failWrite = true
	f.mu.Unlock()
	if err := s.Set("k", []byte("v2"), 0); err == nil {
		t.Fatal("expected the write to fail")
	}
	if err := s.LogFailure(); !errors.Is(err, wal.ErrFailed) {
		t.Fatalf("LogFailure = %v, want wal.ErrFailed", err)
	}

	f.mu.Lock()
	f.failWrite = false // the disk recovers...
	f.mu.Unlock()
	if err := s.LogFailure(); !errors.Is(err, wal.ErrFailed) {
		t.Fatal("...but the failure is permanent")
	}
	mustGet(t, s, "k", "v1") // reads keep working
}
