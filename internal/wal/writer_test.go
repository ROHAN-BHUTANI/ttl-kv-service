package wal

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// test doubles
// ---------------------------------------------------------------------------

var (
	errBoom  = errors.New("boom")
	errClose = errors.New("close failed")
)

// fakeFile is an in-memory File that records every call in order. Behaviour
// hooks run outside its lock so a hook may block (for example a gated Sync).
type fakeFile struct {
	mu              sync.Mutex
	data            bytes.Buffer
	events          []string
	writes, syncs   int
	closes          int
	closed          bool
	writeAfterClose int

	writeFn func(p []byte) (int, error) // returns how many bytes "reached the file"
	syncFn  func() error
	closeFn func() error
}

func (f *fakeFile) Write(p []byte) (int, error) {
	f.mu.Lock()
	f.writes++
	f.events = append(f.events, "write")
	if f.closed {
		f.writeAfterClose++
	}
	fn := f.writeFn
	f.mu.Unlock()

	n, err := len(p), error(nil)
	if fn != nil {
		n, err = fn(p)
	}
	f.mu.Lock()
	f.data.Write(p[:n])
	f.mu.Unlock()
	return n, err
}

func (f *fakeFile) Sync() error {
	f.mu.Lock()
	f.syncs++
	f.events = append(f.events, "sync")
	fn := f.syncFn
	f.mu.Unlock()
	if fn != nil {
		return fn()
	}
	return nil
}

func (f *fakeFile) Close() error {
	f.mu.Lock()
	f.closes++
	f.closed = true
	f.events = append(f.events, "close")
	fn := f.closeFn
	f.mu.Unlock()
	if fn != nil {
		return fn()
	}
	return nil
}

type snapshot struct {
	data                         []byte
	events                       []string
	writes, syncs, closes, after int
}

func (f *fakeFile) snap() snapshot {
	f.mu.Lock()
	defer f.mu.Unlock()
	return snapshot{
		data:   append([]byte(nil), f.data.Bytes()...),
		events: append([]string(nil), f.events...),
		writes: f.writes, syncs: f.syncs, closes: f.closes, after: f.writeAfterClose,
	}
}

// fakeTicker lets a test deliver interval ticks by hand.
type fakeTicker struct {
	c        chan time.Time
	interval atomic.Int64
	stopped  atomic.Bool
	handled  atomic.Int64  // ticks the writer has finished handling
	wake     chan struct{} // signalled whenever handled increases
}

func newFakeTicker() *fakeTicker {
	return &fakeTicker{c: make(chan time.Time), wake: make(chan struct{}, 1)}
}

// tickHandled is passed to newWriter: the writer calls it after each tick.
func (t *fakeTicker) tickHandled() {
	t.handled.Add(1)
	select {
	case t.wake <- struct{}{}:
	default:
	}
}

func (t *fakeTicker) make(d time.Duration) (<-chan time.Time, func()) {
	t.interval.Store(int64(d))
	return t.c, func() { t.stopped.Store(true) }
}

// tick delivers one tick and returns only when the writer has finished handling
// it. (Sending a second tick instead, as an earlier version did, proves only that
// the first is finished: the second is then still running while the test goes on
// to write, and if it runs after the next Append it performs a sync the test did
// not expect. That made TestIntervalTickSyncsOnlyWhenDirty fail a few times in
// 20,000 runs on a multi-core machine.)
func (t *fakeTicker) tick() {
	before := t.handled.Load()
	t.c <- time.Time{}
	for t.handled.Load() == before {
		select {
		case <-t.wake:
		case <-time.After(10 * time.Second): // failure path only
			panic("the writer did not finish handling a tick")
		}
	}
}

func newAlways(t *testing.T, f *fakeFile, header bool) *Writer {
	t.Helper()
	w, err := NewWriter(f, Options{Policy: SyncAlways, WriteHeader: header})
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func newInterval(t *testing.T, f *fakeFile, header bool) (*Writer, *fakeTicker) {
	t.Helper()
	tk := newFakeTicker()
	w, err := newWriter(f, Options{Policy: SyncInterval, Interval: time.Minute, WriteHeader: header}, tk.make, tk.tickHandled)
	if err != nil {
		t.Fatal(err)
	}
	return w, tk
}

func newNone(t *testing.T, f *fakeFile) *Writer {
	t.Helper()
	w, err := NewWriter(f, Options{Policy: SyncNone})
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func rec(i int) Record {
	return Record{Op: OpSet, Key: fmt.Sprintf("key-%d", i), ExpiresAt: int64(i), Value: []byte(fmt.Sprintf("value-%d", i))}
}

func encodeAll(t *testing.T, recs ...Record) []byte {
	t.Helper()
	var out []byte
	for _, r := range recs {
		out = mustAppend(t, out, r)
	}
	return out
}

// decodeAll decodes data as a back-to-back sequence of records and requires a
// clean end, proving the writer produced well-formed, non-interleaved frames.
func decodeAll(t *testing.T, data []byte) []Record {
	t.Helper()
	r := bytes.NewReader(data)
	var out []Record
	for {
		rec, _, err := Decode(r)
		if err == io.EOF {
			return out
		}
		if err != nil {
			t.Fatalf("decoding the written log after %d records: %v", len(out), err)
		}
		out = append(out, rec)
	}
}

func assertEvents(t *testing.T, got snapshot, want ...string) {
	t.Helper()
	if fmt.Sprint(got.events) != fmt.Sprint(want) {
		t.Fatalf("events = %v, want %v", got.events, want)
	}
}

// await fails the test instead of hanging if ch is never signalled.
func await(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second): // failure path only
		t.Fatalf("timed out waiting for %s", what)
	}
}

func within(t *testing.T, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { fn(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second): // failure path only; never waited on when correct
		t.Fatalf("timed out: %s", what)
	}
}

// ---------------------------------------------------------------------------
// options and construction
// ---------------------------------------------------------------------------

func TestNewWriterRejectsInvalidOptions(t *testing.T) {
	cases := []struct {
		name string
		f    File
		opts Options
	}{
		{"nil file", nil, Options{Policy: SyncAlways}},
		{"zero policy", &fakeFile{}, Options{}},
		{"unknown policy", &fakeFile{}, Options{Policy: SyncPolicy(99)}},
		{"interval without interval", &fakeFile{}, Options{Policy: SyncInterval}},
		{"negative interval", &fakeFile{}, Options{Policy: SyncInterval, Interval: -time.Second}},
		{"negative initial size", &fakeFile{}, Options{Policy: SyncAlways, InitialSize: -1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w, err := NewWriter(tc.f, tc.opts)
			if w != nil || !errors.Is(err, ErrInvalidOptions) {
				t.Fatalf("got %v, %v; want nil writer and ErrInvalidOptions", w, err)
			}
		})
	}
}

func TestNewWriterStartsNoGoroutineOnFailure(t *testing.T) {
	f := &fakeFile{writeFn: func([]byte) (int, error) { return 0, errBoom }}
	tk := newFakeTicker()
	w, err := newWriter(f, Options{Policy: SyncInterval, Interval: time.Second, WriteHeader: true}, tk.make, nil)
	if w != nil || !errors.Is(err, errBoom) || !errors.Is(err, ErrFailed) {
		t.Fatalf("got %v, %v; want nil writer and the header write failure", w, err)
	}
	if tk.interval.Load() != 0 {
		t.Fatal("a ticker was created for a writer that failed to construct")
	}
	if s := f.snap(); s.closes != 0 {
		t.Fatal("NewWriter must not close a file it failed to take ownership of")
	}
}

func TestIntervalIsPassedToTheTicker(t *testing.T) {
	tk := newFakeTicker()
	w, err := newWriter(&fakeFile{}, Options{Policy: SyncInterval, Interval: 250 * time.Millisecond}, tk.make, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if got := time.Duration(tk.interval.Load()); got != 250*time.Millisecond {
		t.Fatalf("ticker interval = %v", got)
	}
}

// Exercises the production constructor with a real ticker. The interval is an
// hour, so the ticker never fires and the test does not depend on timing.
func TestNewWriterWithRealTicker(t *testing.T) {
	f := &fakeFile{}
	w, err := NewWriter(f, Options{Policy: SyncInterval, Interval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Append(rec(1)); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	assertEvents(t, f.snap(), "write", "sync", "close")
}

func TestSyncPolicyString(t *testing.T) {
	for p, want := range map[SyncPolicy]string{
		SyncAlways: "always", SyncInterval: "interval", SyncNone: "none", SyncPolicy(7): "SyncPolicy(7)",
	} {
		if p.String() != want {
			t.Errorf("%d.String() = %q, want %q", int(p), p.String(), want)
		}
	}
}

func TestHeaderIsWrittenFirstAndFollowsThePolicy(t *testing.T) {
	hdr := AppendHeader(nil)

	f := &fakeFile{}
	newAlways(t, f, true)
	s := f.snap()
	assertEvents(t, s, "write", "sync")
	if !bytes.Equal(s.data, hdr) {
		t.Fatalf("always: file = %x, want the header %x", s.data, hdr)
	}

	f = &fakeFile{}
	w, _ := newInterval(t, f, true)
	assertEvents(t, f.snap(), "write") // not synced yet
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	assertEvents(t, f.snap(), "write", "sync", "close") // Close makes it durable

	f = &fakeFile{}
	newNone(t, f)
	assertEvents(t, f.snap()) // no header requested, nothing written
	f = &fakeFile{}
	w2, _ := NewWriter(f, Options{Policy: SyncNone, WriteHeader: true})
	assertEvents(t, f.snap(), "write")
	w2.Close()
}

// ---------------------------------------------------------------------------
// SyncAlways
// ---------------------------------------------------------------------------

func TestAlwaysWritesThenSyncsEveryAppend(t *testing.T) {
	f := &fakeFile{}
	w := newAlways(t, f, false)
	recs := []Record{rec(1), {Op: OpDelete, Key: "key-1"}, rec(2)}
	for _, r := range recs {
		if err := w.Append(r); err != nil {
			t.Fatal(err)
		}
	}
	s := f.snap()
	assertEvents(t, s, "write", "sync", "write", "sync", "write", "sync")
	if !bytes.Equal(s.data, encodeAll(t, recs...)) {
		t.Fatal("bytes written differ from the codec's encoding")
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	assertEvents(t, f.snap(), "write", "sync", "write", "sync", "write", "sync", "close") // no extra sync
}

// Append must not report success until Sync has returned.
func TestAlwaysDoesNotAcknowledgeBeforeSyncReturns(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	f := &fakeFile{syncFn: func() error { close(started); <-release; return nil }}
	w := newAlways(t, f, false)

	result := make(chan error, 1)
	go func() { result <- w.Append(rec(1)) }()
	await(t, started, "Sync to start") // Sync is now blocked, so Append cannot have finished
	select {
	case err := <-result:
		t.Fatalf("Append returned (%v) while Sync was still running", err)
	default:
	}
	close(release)
	within(t, "Append after Sync was released", func() {
		if err := <-result; err != nil {
			t.Errorf("Append = %v", err)
		}
	})
}

func TestAlwaysWriteErrorFailsTheWriter(t *testing.T) {
	f := &fakeFile{writeFn: func(p []byte) (int, error) { return 0, errBoom }}
	w := newAlways(t, f, false)

	err := w.Append(rec(1))
	if !errors.Is(err, ErrFailed) || !errors.Is(err, errBoom) {
		t.Fatalf("err = %v, want ErrFailed wrapping the write error", err)
	}
	if s := f.snap(); s.syncs != 0 {
		t.Fatal("Sync must not run after a failed write")
	}
	// Later appends are refused without touching the file.
	if err2 := w.Append(rec(2)); !errors.Is(err2, ErrFailed) || !errors.Is(err2, errBoom) {
		t.Fatalf("second Append = %v, want the original failure", err2)
	}
	if s := f.snap(); s.writes != 1 {
		t.Fatalf("file was written %d times, want 1", s.writes)
	}
}

func TestPartialWriteWithErrorFailsTheWriter(t *testing.T) {
	f := &fakeFile{writeFn: func(p []byte) (int, error) { return 3, errBoom }}
	w := newAlways(t, f, false)
	err := w.Append(rec(1))
	if !errors.Is(err, ErrFailed) || !errors.Is(err, errBoom) {
		t.Fatalf("err = %v", err)
	}
	if s := f.snap(); len(s.data) != 3 {
		t.Fatalf("expected the 3 bytes that reached the file to stay there, got %d", len(s.data))
	}
	if err := w.Append(rec(2)); !errors.Is(err, ErrFailed) {
		t.Fatalf("append after a partial write = %v, want refusal", err)
	}
	if s := f.snap(); s.writes != 1 {
		t.Fatal("no further writes may follow a partial record")
	}
}

func TestShortWriteWithoutErrorIsAFailure(t *testing.T) {
	for _, policy := range []string{"always", "interval", "none"} {
		t.Run(policy, func(t *testing.T) {
			f := &fakeFile{writeFn: func(p []byte) (int, error) { return len(p) - 1, nil }}
			var w *Writer
			switch policy {
			case "always":
				w = newAlways(t, f, false)
			case "interval":
				w, _ = newInterval(t, f, false)
			default:
				w = newNone(t, f)
			}
			err := w.Append(rec(1))
			if !errors.Is(err, io.ErrShortWrite) || !errors.Is(err, ErrFailed) {
				t.Fatalf("err = %v, want ErrFailed wrapping io.ErrShortWrite", err)
			}
			if s := f.snap(); s.syncs != 0 {
				t.Fatal("no Sync after a short write")
			}
			if err := w.Append(rec(2)); !errors.Is(err, ErrFailed) {
				t.Fatalf("append after a short write = %v", err)
			}
			w.Close()
		})
	}
}

func TestAlwaysSyncErrorFailsTheWriter(t *testing.T) {
	f := &fakeFile{syncFn: func() error { return errBoom }}
	w := newAlways(t, f, false)

	err := w.Append(rec(1))
	if !errors.Is(err, ErrFailed) || !errors.Is(err, errBoom) {
		t.Fatalf("err = %v, want ErrFailed wrapping the sync error", err)
	}
	s := f.snap()
	if s.writes != 1 || len(s.data) == 0 {
		t.Fatal("the record was written before Sync failed; the double should show it present")
	}
	if err := w.Append(rec(2)); !errors.Is(err, ErrFailed) || !errors.Is(err, errBoom) {
		t.Fatalf("append after a failed Sync = %v, want the original failure", err)
	}
	if s := f.snap(); s.writes != 1 || s.syncs != 1 {
		t.Fatalf("writes=%d syncs=%d, want no further file activity", s.writes, s.syncs)
	}
}

func TestInvalidRecordDoesNotFailTheWriter(t *testing.T) {
	f := &fakeFile{}
	w := newAlways(t, f, false)
	bad := Record{Op: OpDelete, Key: "k", Value: []byte("not allowed")}
	if err := w.Append(bad); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("err = %v, want ErrInvalidRecord", err)
	}
	if s := f.snap(); s.writes != 0 || s.syncs != 0 {
		t.Fatal("an invalid record must not touch the file")
	}
	if err := w.Append(rec(1)); err != nil {
		t.Fatalf("writer should still work after rejecting an invalid record: %v", err)
	}
}

// ---------------------------------------------------------------------------
// SyncInterval
// ---------------------------------------------------------------------------

// Success from Append under SyncInterval is not durability.
func TestIntervalAppendReturnsBeforeAnySync(t *testing.T) {
	f := &fakeFile{}
	w, _ := newInterval(t, f, false)
	for i := 0; i < 5; i++ {
		if err := w.Append(rec(i)); err != nil {
			t.Fatal(err)
		}
	}
	s := f.snap()
	if s.syncs != 0 {
		t.Fatalf("%d Sync calls before any tick; Append must not sync in interval mode", s.syncs)
	}
	if s.writes != 5 {
		t.Fatalf("writes = %d, want 5 (each record is written immediately)", s.writes)
	}
	w.Close()
}

func TestIntervalTickSyncsOnlyWhenDirty(t *testing.T) {
	f := &fakeFile{}
	w, tk := newInterval(t, f, false)

	tk.tick() // nothing written yet
	if s := f.snap(); s.syncs != 0 {
		t.Fatalf("synced %d times with nothing to sync", s.syncs)
	}

	w.Append(rec(1))
	w.Append(rec(2))
	tk.tick() // one sync covers both records
	if s := f.snap(); s.syncs != 1 {
		t.Fatalf("syncs = %d, want 1 for a batch of two records", s.syncs)
	}

	tk.tick() // clean again
	if s := f.snap(); s.syncs != 1 {
		t.Fatalf("syncs = %d after an idle tick, want still 1", s.syncs)
	}

	w.Append(rec(3))
	tk.tick()
	if s := f.snap(); s.syncs != 2 {
		t.Fatalf("syncs = %d, want 2", s.syncs)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if s := f.snap(); s.syncs != 2 {
		t.Fatalf("Close synced again although nothing was pending (syncs=%d)", s.syncs)
	}
}

func TestIntervalSyncOrderedAfterTheWritesItCovers(t *testing.T) {
	f := &fakeFile{}
	w, tk := newInterval(t, f, false)
	w.Append(rec(1))
	w.Append(rec(2))
	tk.tick()
	w.Append(rec(3))
	assertEvents(t, f.snap(), "write", "write", "sync", "write")
	w.Close()
}

// A slow background Sync must not block Append, and writes made meanwhile must
// be picked up by the next tick.
func TestIntervalAppendIsNotBlockedByARunningSync(t *testing.T) {
	started := make(chan struct{}, 4)
	release := make(chan struct{})
	f := &fakeFile{syncFn: func() error { started <- struct{}{}; <-release; return nil }}
	w, tk := newInterval(t, f, false)

	w.Append(rec(1))
	tk.c <- time.Time{} // starts a sync that blocks
	await(t, started, "the first background sync")

	within(t, "Append while a background Sync is running", func() {
		if err := w.Append(rec(2)); err != nil {
			t.Errorf("Append during Sync = %v", err)
		}
	})

	close(release)      // first sync finishes; record 2 is still unsynced
	tk.c <- time.Time{} // second tick must sync it
	await(t, started, "the second background sync")
	within(t, "Close", func() {
		if err := w.Close(); err != nil {
			t.Errorf("Close = %v", err)
		}
	})
	s := f.snap()
	if s.syncs != 2 {
		t.Fatalf("syncs = %d, want 2 (record 2 was written during the first sync)", s.syncs)
	}
	if got := decodeAll(t, s.data); len(got) != 2 {
		t.Fatalf("log holds %d records, want 2", len(got))
	}
}

func TestIntervalBackgroundSyncErrorFailsTheNextAppend(t *testing.T) {
	f := &fakeFile{syncFn: func() error { return errBoom }}
	w, tk := newInterval(t, f, false)

	if err := w.Append(rec(1)); err != nil {
		t.Fatal("this Append cannot know the later sync will fail:", err)
	}
	tk.tick() // background sync fails
	err := w.Append(rec(2))
	if !errors.Is(err, ErrFailed) || !errors.Is(err, errBoom) {
		t.Fatalf("Append after a failed background sync = %v", err)
	}
	if s := f.snap(); s.writes != 1 {
		t.Fatalf("writes = %d, want 1 (no write after the failure)", s.writes)
	}
	cerr := w.Close()
	if !errors.Is(cerr, ErrFailed) || !errors.Is(cerr, errBoom) {
		t.Fatalf("Close = %v, want the sync failure", cerr)
	}
	if s := f.snap(); s.closes != 1 {
		t.Fatalf("file closed %d times, want 1", s.closes)
	}
}

func TestIntervalCloseSyncsPendingRecords(t *testing.T) {
	f := &fakeFile{}
	w, _ := newInterval(t, f, false)
	w.Append(rec(1))
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	assertEvents(t, f.snap(), "write", "sync", "close")
}

func TestIntervalCloseSyncFailureIsReportedAndFileStillClosed(t *testing.T) {
	f := &fakeFile{syncFn: func() error { return errBoom }}
	w, _ := newInterval(t, f, false)
	w.Append(rec(1))
	err := w.Close()
	if !errors.Is(err, ErrFailed) || !errors.Is(err, errBoom) {
		t.Fatalf("Close = %v, want the final sync failure", err)
	}
	if s := f.snap(); s.closes != 1 {
		t.Fatal("the file must still be closed")
	}
}

func TestIntervalCloseStopsTheBackgroundGoroutine(t *testing.T) {
	w, tk := newInterval(t, &fakeFile{}, false)
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-w.done:
	default:
		t.Fatal("background goroutine had not exited when Close returned")
	}
	if !tk.stopped.Load() {
		t.Fatal("ticker was not stopped")
	}
}

// Close must not close the file while a background Sync is still running. The
// test needs no timing: Close announces that it has begun shutting down by
// closing w.stop, and from then on it can only finish after the goroutine,
// which is blocked inside Sync, has exited. The shared event log then proves
// the order in which things actually happened.
func TestCloseWaitsForAnInFlightBackgroundSync(t *testing.T) {
	var mu sync.Mutex
	var order []string
	note := func(ev string) { mu.Lock(); order = append(order, ev); mu.Unlock() }

	started := make(chan struct{})
	release := make(chan struct{})
	f := &fakeFile{
		syncFn:  func() error { close(started); <-release; note("sync-returned"); return nil },
		closeFn: func() error { note("file-closed"); return nil },
	}
	w, tk := newInterval(t, f, false)
	w.Append(rec(1))
	tk.c <- time.Time{}
	await(t, started, "the background sync to start")

	closed := make(chan error, 1)
	go func() {
		err := w.Close()
		note("close-returned")
		closed <- err
	}()
	await(t, w.stop, "Close to begin shutting down")
	note("releasing-sync")
	close(release)
	within(t, "Close after the sync was released", func() {
		if err := <-closed; err != nil {
			t.Errorf("Close = %v", err)
		}
	})

	mu.Lock()
	got := fmt.Sprint(order)
	mu.Unlock()
	if want := fmt.Sprint([]string{"releasing-sync", "sync-returned", "file-closed", "close-returned"}); got != want {
		t.Fatalf("order of events = %s, want %s", got, want)
	}
	if s := f.snap(); s.closes != 1 || s.syncs != 1 {
		t.Fatalf("syncs=%d closes=%d, want 1 and 1", s.syncs, s.closes)
	}
}

// ---------------------------------------------------------------------------
// SyncNone
// ---------------------------------------------------------------------------

func TestNoneNeverSyncs(t *testing.T) {
	f := &fakeFile{}
	w := newNone(t, f)
	for i := 0; i < 3; i++ {
		if err := w.Append(rec(i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	s := f.snap()
	if s.syncs != 0 {
		t.Fatalf("SyncNone called Sync %d times", s.syncs)
	}
	assertEvents(t, s, "write", "write", "write", "close")
	if !bytes.Equal(s.data, encodeAll(t, rec(0), rec(1), rec(2))) {
		t.Fatal("written bytes differ from the codec's encoding")
	}
}

func TestNoneWriteErrorStillFailsTheWriter(t *testing.T) {
	f := &fakeFile{writeFn: func([]byte) (int, error) { return 0, errBoom }}
	w := newNone(t, f)
	if err := w.Append(rec(1)); !errors.Is(err, ErrFailed) || !errors.Is(err, errBoom) {
		t.Fatalf("err = %v", err)
	}
	if err := w.Append(rec(2)); !errors.Is(err, ErrFailed) {
		t.Fatalf("second err = %v", err)
	}
}

// ---------------------------------------------------------------------------
// Close
// ---------------------------------------------------------------------------

func TestCloseIsIdempotent(t *testing.T) {
	f := &fakeFile{}
	w := newAlways(t, f, false)
	for i := 0; i < 3; i++ {
		if err := w.Close(); err != nil {
			t.Fatalf("Close #%d = %v", i+1, err)
		}
	}
	if s := f.snap(); s.closes != 1 {
		t.Fatalf("file closed %d times, want exactly 1", s.closes)
	}
}

func TestCloseErrorIsReturnedEveryTime(t *testing.T) {
	f := &fakeFile{closeFn: func() error { return errClose }}
	w := newAlways(t, f, false)
	first := w.Close()
	if !errors.Is(first, errClose) {
		t.Fatalf("Close = %v, want the file's close error", first)
	}
	if again := w.Close(); again != first {
		t.Fatalf("second Close = %v, want the identical result %v", again, first)
	}
	if s := f.snap(); s.closes != 1 {
		t.Fatalf("file closed %d times, want 1", s.closes)
	}
}

func TestCloseAfterFailureReportsBothErrors(t *testing.T) {
	f := &fakeFile{
		writeFn: func([]byte) (int, error) { return 0, errBoom },
		closeFn: func() error { return errClose },
	}
	w := newAlways(t, f, false)
	w.Append(rec(1))
	err := w.Close()
	if !errors.Is(err, ErrFailed) || !errors.Is(err, errBoom) || !errors.Is(err, errClose) {
		t.Fatalf("Close = %v, want the failure joined with the close error", err)
	}
	if s := f.snap(); s.closes != 1 {
		t.Fatal("the file must be closed even though the writer had failed")
	}
}

func TestAppendAfterCloseIsRejected(t *testing.T) {
	f := &fakeFile{}
	w := newAlways(t, f, false)
	w.Close()
	if err := w.Append(rec(1)); !errors.Is(err, ErrClosed) {
		t.Fatalf("err = %v, want ErrClosed", err)
	}
	if s := f.snap(); s.writes != 0 {
		t.Fatal("write after close")
	}
}

func TestConcurrentCloseCallsAgree(t *testing.T) {
	f := &fakeFile{closeFn: func() error { return errClose }}
	w, _ := newInterval(t, f, false)
	w.Append(rec(1))

	const n = 16
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) { defer wg.Done(); errs[i] = w.Close() }(i)
	}
	within(t, "concurrent Close calls", wg.Wait)
	for i, err := range errs {
		if err != errs[0] || !errors.Is(err, errClose) {
			t.Fatalf("Close #%d = %v, want the same result as #0 (%v)", i, err, errs[0])
		}
	}
	if s := f.snap(); s.closes != 1 || s.syncs != 1 {
		t.Fatalf("closes=%d syncs=%d, want 1 and 1", s.closes, s.syncs)
	}
}

// ---------------------------------------------------------------------------
// concurrency
// ---------------------------------------------------------------------------

func TestConcurrentAppendsProduceWellFormedFrames(t *testing.T) {
	for _, policy := range []string{"always", "interval", "none"} {
		t.Run(policy, func(t *testing.T) {
			f := &fakeFile{}
			var w *Writer
			var tk *fakeTicker
			switch policy {
			case "always":
				w = newAlways(t, f, false)
			case "interval":
				w, tk = newInterval(t, f, false)
			default:
				w = newNone(t, f)
			}

			const goroutines, perGoroutine = 8, 100
			var wg sync.WaitGroup
			for g := 0; g < goroutines; g++ {
				wg.Add(1)
				go func(g int) {
					defer wg.Done()
					for i := 0; i < perGoroutine; i++ {
						if err := w.Append(rec(g*1000 + i)); err != nil {
							t.Errorf("goroutine %d: %v", g, err)
							return
						}
						if tk != nil && i%25 == 0 {
							select { // occasionally let the background sync run too
							case tk.c <- time.Time{}:
							default:
							}
						}
					}
				}(g)
			}
			wg.Wait()
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}

			s := f.snap()
			got := decodeAll(t, s.data)
			if len(got) != goroutines*perGoroutine {
				t.Fatalf("decoded %d records, want %d", len(got), goroutines*perGoroutine)
			}
			seen := map[string]bool{}
			for _, r := range got {
				if seen[r.Key] {
					t.Fatalf("duplicate record %q", r.Key)
				}
				seen[r.Key] = true
			}
			if policy == "always" && s.syncs != goroutines*perGoroutine {
				t.Fatalf("always: %d syncs for %d appends", s.syncs, goroutines*perGoroutine)
			}
			if policy == "none" && s.syncs != 0 {
				t.Fatalf("none: %d syncs", s.syncs)
			}
		})
	}
}

// Appends racing with Close: everything acknowledged is in the file, nothing
// is written after the file is closed, and every goroutine terminates.
func TestAppendsRacingWithCloseNeverWriteAfterClose(t *testing.T) {
	for _, policy := range []string{"always", "interval", "none"} {
		t.Run(policy, func(t *testing.T) {
			f := &fakeFile{}
			var w *Writer
			switch policy {
			case "always":
				w = newAlways(t, f, false)
			case "interval":
				w, _ = newInterval(t, f, false)
			default:
				w = newNone(t, f)
			}

			var acked atomic.Int64
			var wg sync.WaitGroup
			started := make(chan struct{}, 4)
			for g := 0; g < 4; g++ {
				wg.Add(1)
				go func(g int) {
					defer wg.Done()
					for i := 0; ; i++ {
						err := w.Append(rec(g*100000 + i))
						if i == 0 {
							started <- struct{}{}
						}
						if err != nil {
							if !errors.Is(err, ErrClosed) {
								t.Errorf("unexpected error: %v", err)
							}
							return
						}
						acked.Add(1)
					}
				}(g)
			}
			for g := 0; g < 4; g++ {
				await(t, started, "each appender's first Append")
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			within(t, "appenders to notice the writer is closed", wg.Wait)

			s := f.snap()
			if s.after != 0 {
				t.Fatalf("%d writes happened after the file was closed", s.after)
			}
			if got := int64(len(decodeAll(t, s.data))); got != acked.Load() {
				t.Fatalf("file holds %d records but %d appends were acknowledged", got, acked.Load())
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Err
// ---------------------------------------------------------------------------

func TestErrIsNilUntilTheWriterFailsAndThenStaysSet(t *testing.T) {
	f := &fakeFile{}
	w := newAlways(t, f, false)
	if err := w.Err(); err != nil {
		t.Fatalf("Err of a healthy writer = %v", err)
	}
	if err := w.Append(rec(1)); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.writeFn = func([]byte) (int, error) { return 0, errBoom }
	f.mu.Unlock()
	if err := w.Append(rec(2)); err == nil {
		t.Fatal("expected the append to fail")
	}
	first := w.Err()
	if !errors.Is(first, ErrFailed) || !errors.Is(first, errBoom) {
		t.Fatalf("Err = %v, want ErrFailed wrapping the write error", first)
	}
	w.Append(rec(3))
	if w.Err() != first {
		t.Fatal("the recorded failure must not change once set")
	}
	if cerr := w.Close(); !errors.Is(cerr, ErrFailed) {
		t.Fatalf("Close = %v", cerr)
	}
	if w.Err() != first {
		t.Fatal("Close must not clear the recorded failure")
	}
}

// A failed background sync is visible through Err immediately, even if the
// caller never appends again.
func TestErrReportsABackgroundSyncFailureWithoutAnotherAppend(t *testing.T) {
	f := &fakeFile{syncFn: func() error { return errBoom }}
	w, tk := newInterval(t, f, false)
	if err := w.Append(rec(1)); err != nil {
		t.Fatal(err)
	}
	if w.Err() != nil {
		t.Fatal("nothing has failed yet")
	}
	tk.tick() // the background sync fails
	if err := w.Err(); !errors.Is(err, ErrFailed) || !errors.Is(err, errBoom) {
		t.Fatalf("Err = %v, want the background sync failure", err)
	}
	w.Close()
}

func TestErrIsNilAfterACleanClose(t *testing.T) {
	w := newAlways(t, &fakeFile{}, false)
	w.Append(rec(1))
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := w.Err(); err != nil {
		t.Fatalf("Err after a clean Close = %v", err)
	}
}

// ---------------------------------------------------------------------------
// Size
// ---------------------------------------------------------------------------

func TestSizeEqualsTheBytesInTheFile(t *testing.T) {
	f := &fakeFile{}
	w, err := NewWriter(f, Options{Policy: SyncNone, WriteHeader: true})
	if err != nil {
		t.Fatal(err)
	}
	if w.Size() != int64(HeaderSize) {
		t.Fatalf("after the header Size = %d, want %d", w.Size(), HeaderSize)
	}
	for i := 0; i < 5; i++ {
		if err := w.Append(Record{Op: OpSet, Key: fmt.Sprint("k", i), Value: bytes.Repeat([]byte("v"), i*100)}); err != nil {
			t.Fatal(err)
		}
		if w.Size() != int64(f.data.Len()) {
			t.Fatalf("Size = %d, file holds %d", w.Size(), f.data.Len())
		}
	}
	if err := w.Append(Record{Op: OpDelete, Key: "k1"}); err != nil || w.Size() != int64(f.data.Len()) {
		t.Fatalf("after a delete: %v, Size %d, file %d", err, w.Size(), f.data.Len())
	}
}

func TestSizeStartsFromInitialSizeAndIgnoresRejectedRecords(t *testing.T) {
	f := &fakeFile{}
	w, err := NewWriter(f, Options{Policy: SyncAlways, InitialSize: 1000})
	if err != nil {
		t.Fatal(err)
	}
	if w.Size() != 1000 {
		t.Fatalf("Size = %d, want 1000", w.Size())
	}
	if err := w.Append(Record{Op: OpSet, Key: string(make([]byte, MaxKeyBytes+1))}); !errors.Is(err, ErrInvalidRecord) {
		t.Fatalf("want ErrInvalidRecord, got %v", err)
	}
	if w.Size() != 1000 {
		t.Fatalf("a rejected record changed Size to %d", w.Size())
	}
	if err := w.Append(Record{Op: OpSet, Key: "k", Value: []byte("v")}); err != nil || w.Size() != 1000+int64(f.data.Len()) {
		t.Fatalf("err %v, Size %d, wrote %d", err, w.Size(), f.data.Len())
	}
}

func TestSizeCountsAPartialWrite(t *testing.T) {
	f := &fakeFile{writeFn: func(p []byte) (int, error) { return 3, errBoom }}
	w, err := NewWriter(f, Options{Policy: SyncNone})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Append(Record{Op: OpSet, Key: "k", Value: []byte("v")}); err == nil {
		t.Fatal("expected a failure")
	}
	if w.Size() != 3 {
		t.Fatalf("Size = %d, want the 3 bytes that reached the file", w.Size())
	}
}
