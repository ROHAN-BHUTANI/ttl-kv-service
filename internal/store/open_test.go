package store

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ROHAN-BHUTANI/ttl-kv-service/internal/wal"
)

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

var errFault = errors.New("injected fault")

func logPath(dir string) string { return filepath.Join(dir, logFileName) }

// fastOpts uses the SyncNone policy: the tests below restart a store inside one
// process, where data written but not fsynced is still visible, so skipping
// fsync only makes the tests fast. Crash durability is a separate matter.
func fastOpts(dir string) Options { return Options{Dir: dir, Policy: wal.SyncNone} }

func mustOpen(t *testing.T, dir string) *Store {
	t.Helper()
	s, err := Open(fastOpts(dir))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return s
}

func mustClose(t *testing.T, s *Store) {
	t.Helper()
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func fileBytes(t *testing.T, dir string) []byte {
	t.Helper()
	b, err := os.ReadFile(logPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func writeLog(t *testing.T, dir string, data []byte) {
	t.Helper()
	if err := os.WriteFile(logPath(dir), data, 0o644); err != nil {
		t.Fatal(err)
	}
}

// buildLogFile returns header + records and the start offset of each record.
func buildLogFile(t *testing.T, recs []wal.Record) (data []byte, starts []int) {
	t.Helper()
	data = wal.AppendHeader(nil)
	for _, r := range recs {
		starts = append(starts, len(data))
		var err error
		if data, err = wal.Append(data, r); err != nil {
			t.Fatal(err)
		}
	}
	return data, starts
}

func set(key, val string) wal.Record {
	return wal.Record{Op: wal.OpSet, Key: key, Value: []byte(val)}
}
func del(key string) wal.Record { return wal.Record{Op: wal.OpDelete, Key: key} }

// sampleLog: a=1, b=2, a=3 (update), delete b, c=4. Final state: a=3, c=4.
func sampleLog() []wal.Record {
	return []wal.Record{set("a", "1"), set("b", "2"), set("a", "3"), del("b"), set("c", "4")}
}

func assertState(t *testing.T, s *Store, want map[string]string) {
	t.Helper()
	for k, v := range want {
		mustGet(t, s, k, v)
	}
	for _, k := range []string{"a", "b", "c", "d"} {
		if _, ok := want[k]; !ok {
			mustMiss(t, s, k)
		}
	}
	if s.Len() != len(want) {
		t.Fatalf("Len = %d, want %d", s.Len(), len(want))
	}
}

func asCorruption(t *testing.T, err error) *wal.CorruptionError {
	t.Helper()
	var ce *wal.CorruptionError
	if !errors.As(err, &ce) || !errors.Is(err, wal.ErrCorruptLog) {
		t.Fatalf("error = %v, want a *wal.CorruptionError", err)
	}
	return ce
}

// assertDirFree checks that a failed or finished Open left the directory
// unlocked.
func assertDirFree(t *testing.T, dir string) {
	t.Helper()
	l, err := wal.LockDir(dir)
	if err != nil {
		t.Fatalf("the data directory is still locked: %v", err)
	}
	l.Unlock()
}

// ---------------------------------------------------------------------------
// creation and basic restart
// ---------------------------------------------------------------------------

func TestOpenCreatesANewLog(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "nested", "data") // does not exist yet
	s, err := Open(fastOpts(dir))
	if err != nil {
		t.Fatal(err)
	}
	rec := s.Recovery()
	if !rec.Initialised || rec.Records != 0 || rec.Keys != 0 || rec.TruncatedTail != nil {
		t.Fatalf("Recovery = %+v", rec)
	}
	mustClose(t, s)
	if got := fileBytes(t, dir); !bytes.Equal(got, wal.AppendHeader(nil)) {
		t.Fatalf("a new log should contain exactly the header, got %x", got)
	}
}

func TestRestartReplaysSetsUpdatesAndDeletes(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	mustSet(t, s, "a", "1", 0)
	mustSet(t, s, "b", "2", 0)
	mustSet(t, s, "a", "3", 0) // update
	if ok, err := s.Delete("b"); !ok || err != nil {
		t.Fatalf("Delete = %v,%v", ok, err)
	}
	mustSet(t, s, "c", "4", 0)
	mustClose(t, s)

	s = mustOpen(t, dir)
	defer s.Close()
	assertState(t, s, map[string]string{"a": "3", "c": "4"})
	rec := s.Recovery()
	if rec.Initialised || rec.Records != 5 || rec.Keys != 2 || rec.TruncatedTail != nil {
		t.Fatalf("Recovery = %+v, want 5 records, 2 keys, nothing repaired", rec)
	}
}

func TestOpenReplaysAHandWrittenLog(t *testing.T) {
	dir := t.TempDir()
	data, _ := buildLogFile(t, sampleLog())
	writeLog(t, dir, data)
	s := mustOpen(t, dir)
	defer s.Close()
	assertState(t, s, map[string]string{"a": "3", "c": "4"})
}

func TestRepeatedRestartsAreIdempotent(t *testing.T) {
	dir := t.TempDir()
	data, _ := buildLogFile(t, sampleLog())
	writeLog(t, dir, data)
	for i := 0; i < 10; i++ {
		s := mustOpen(t, dir)
		assertState(t, s, map[string]string{"a": "3", "c": "4"})
		mustClose(t, s)
		if got := fileBytes(t, dir); !bytes.Equal(got, data) {
			t.Fatalf("restart %d changed the file", i+1)
		}
	}
}

func TestRandomOperationsAcrossManyRestartsMatchAModel(t *testing.T) {
	dir := t.TempDir()
	model := map[string]string{}
	r := rand.New(rand.NewSource(7))
	for cycle := 0; cycle < 25; cycle++ {
		s := mustOpen(t, dir)
		for i := 0; i < 12; i++ {
			k := fmt.Sprintf("k%d", i)
			v, ok := s.Get(k)
			if want, wok := model[k]; ok != wok || (ok && string(v) != want) {
				t.Fatalf("cycle %d: key %s = %q,%v after restart, model has %q,%v", cycle, k, v, ok, want, wok)
			}
		}
		for i := 0; i < 60; i++ {
			k := fmt.Sprintf("k%d", r.Intn(12))
			if r.Intn(4) == 0 {
				if _, err := s.Delete(k); err != nil {
					t.Fatal(err)
				}
				delete(model, k)
			} else {
				v := fmt.Sprintf("v%d-%d", cycle, i)
				mustSet(t, s, k, v, 0)
				model[k] = v
			}
		}
		mustClose(t, s)
	}
}

// ---------------------------------------------------------------------------
// expiry
// ---------------------------------------------------------------------------

func clockDeps(c *fakeClock) deps {
	d := realDeps()
	d.now = c.now
	return d
}

func openAt(t *testing.T, dir string, d deps) *Store {
	t.Helper()
	s, err := open(fastOpts(dir), d)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return s
}

func TestExpiredKeysDoNotReappearAfterRestart(t *testing.T) {
	clock := newFakeClock(time.Unix(1_700_000_000, 0))
	d := clockDeps(clock)
	dir := t.TempDir()

	s := openAt(t, dir, d)
	mustSet(t, s, "hour", "v", time.Hour)
	mustSet(t, s, "ten", "v", 10*time.Second)
	mustSet(t, s, "forever", "v", 0)
	mustSet(t, s, "resurrect", "OLD", 0)
	mustSet(t, s, "resurrect", "NEW", 5*time.Second) // the overwrite is what expires
	mustSet(t, s, "lazy", "v", time.Second)
	clock.advance(2 * time.Second)
	mustMiss(t, s, "lazy") // removed lazily while running: nothing is logged for that
	mustClose(t, s)

	clock.advance(30 * time.Second)
	s = openAt(t, dir, d)
	if rec := s.Recovery(); rec.Keys != 2 || rec.Records != 6 {
		t.Fatalf("Recovery = %+v, want 2 live keys out of 6 records", rec)
	}
	mustGet(t, s, "hour", "v")
	mustGet(t, s, "forever", "v")
	mustMiss(t, s, "ten")
	mustMiss(t, s, "lazy")
	mustMiss(t, s, "resurrect") // an expired overwrite must not bring back "OLD"
	mustClose(t, s)

	clock.advance(2 * time.Hour)
	s = openAt(t, dir, d)
	defer s.Close()
	mustMiss(t, s, "hour")
	mustGet(t, s, "forever", "v")
}

// Expiry is an absolute time: time spent down counts, and a restart does not
// restart the clock.
func TestExpiryIsAbsoluteAcrossRestarts(t *testing.T) {
	clock := newFakeClock(time.Unix(1_700_000_000, 0))
	d := clockDeps(clock)
	dir := t.TempDir()

	s := openAt(t, dir, d)
	mustSet(t, s, "k", "v", 100*time.Second)
	mustClose(t, s)

	clock.advance(60 * time.Second) // 40 s left
	s = openAt(t, dir, d)
	mustGet(t, s, "k", "v")
	mustClose(t, s)

	clock.advance(39 * time.Second) // 1 s left
	s = openAt(t, dir, d)
	mustGet(t, s, "k", "v")
	clock.advance(1 * time.Second) // exactly at expiry
	mustMiss(t, s, "k")
	mustClose(t, s)

	s = openAt(t, dir, d) // same instant, restarted
	defer s.Close()
	mustMiss(t, s, "k")
}

// ---------------------------------------------------------------------------
// an incomplete final write is removed; nothing else is
// ---------------------------------------------------------------------------

func TestOpenRemovesATruncatedFinalRecordAtEveryOffset(t *testing.T) {
	recs := sampleLog()
	full, starts := buildLogFile(t, recs)
	last := starts[len(starts)-1]
	for cut := last + 1; cut < len(full); cut++ {
		dir := t.TempDir()
		writeLog(t, dir, full[:cut])

		s := mustOpen(t, dir)
		rec := s.Recovery()
		if rec.TruncatedTail == nil || rec.TruncatedTail.Offset != int64(last) || rec.TruncatedTail.Bytes != int64(cut-last) || rec.Records != 4 {
			t.Fatalf("cut at %d: Recovery = %+v / %+v", cut, rec, rec.TruncatedTail)
		}
		assertState(t, s, map[string]string{"a": "3"}) // state before the last record
		if fi, _ := os.Stat(logPath(dir)); fi.Size() != int64(last) {
			t.Fatalf("cut at %d: file is %d bytes, want it cut back to %d", cut, fi.Size(), last)
		}
		mustSet(t, s, "d", "new", 0) // appends continue after the valid end
		mustClose(t, s)

		s = mustOpen(t, dir) // and a second recovery finds a clean log
		if r := s.Recovery(); r.TruncatedTail != nil || r.Records != 5 {
			t.Fatalf("cut at %d: second Open Recovery = %+v", cut, r)
		}
		assertState(t, s, map[string]string{"a": "3", "d": "new"})
		mustClose(t, s)
	}
}

func TestOpenRemovesAZeroFilledTail(t *testing.T) {
	data, _ := buildLogFile(t, sampleLog())
	for _, z := range []int{1, 8, 13, 100, 5000} {
		dir := t.TempDir()
		writeLog(t, dir, append(append([]byte(nil), data...), make([]byte, z)...))
		s := mustOpen(t, dir)
		if tt := s.Recovery().TruncatedTail; tt == nil || tt.Kind != wal.TornZeroTail || tt.Bytes != int64(z) {
			t.Fatalf("%d zeros: TruncatedTail = %+v", z, tt)
		}
		assertState(t, s, map[string]string{"a": "3", "c": "4"})
		mustClose(t, s)
		if got := fileBytes(t, dir); !bytes.Equal(got, data) {
			t.Fatalf("%d zeros: the file was not cut back to the valid log", z)
		}
	}
}

// ---------------------------------------------------------------------------
// corruption stops startup and leaves the file exactly as found
// ---------------------------------------------------------------------------

func assertRefusedUntouched(t *testing.T, dir string, damaged []byte, wantOffset int64, wantCause error) {
	t.Helper()
	writeLog(t, dir, damaged)
	s, err := Open(fastOpts(dir))
	if s != nil || err == nil {
		t.Fatal("Open must refuse a corrupt log and return no store")
	}
	ce := asCorruption(t, err)
	if ce.Offset != wantOffset {
		t.Fatalf("offset = %d, want %d (%v)", ce.Offset, wantOffset, err)
	}
	if wantCause != nil && !errors.Is(err, wantCause) {
		t.Fatalf("error %v does not match %v", err, wantCause)
	}
	if !strings.Contains(err.Error(), fmt.Sprint(wantOffset)) {
		t.Fatalf("error %q should state the byte offset %d", err, wantOffset)
	}
	if got := fileBytes(t, dir); !bytes.Equal(got, damaged) {
		t.Fatal("a refused log must be left byte for byte as it was found (nothing truncated or repaired)")
	}
	assertDirFree(t, dir)
}

func TestOpenRefusesCorruptionInTheMiddleOfTheLog(t *testing.T) {
	data, starts := buildLogFile(t, sampleLog())
	damaged := append([]byte(nil), data...)
	damaged[starts[2]+9] ^= 0x40 // inside the third record
	assertRefusedUntouched(t, t.TempDir(), damaged, int64(starts[2]), nil)
}

func TestOpenRefusesACompleteFinalRecordWithABadChecksum(t *testing.T) {
	data, starts := buildLogFile(t, sampleLog())
	damaged := append([]byte(nil), data...)
	damaged[len(damaged)-1] ^= 0xFF
	assertRefusedUntouched(t, t.TempDir(), damaged, int64(starts[len(starts)-1]), wal.ErrChecksum)
}

func TestOpenRefusesZerosFollowedByData(t *testing.T) {
	data, starts := buildLogFile(t, sampleLog())
	more, _ := buildLogFile(t, []wal.Record{set("z", "z")})
	damaged := append(append(append([]byte(nil), data...), make([]byte, 20)...), more[wal.HeaderSize:]...)
	assertRefusedUntouched(t, t.TempDir(), damaged, int64(len(data)), nil)
	_ = starts
}

func TestOpenRefusesBadMagicAndUnknownVersion(t *testing.T) {
	data, _ := buildLogFile(t, sampleLog())
	badMagic := append([]byte(nil), data...)
	badMagic[0] = 'X'
	assertRefusedUntouched(t, t.TempDir(), badMagic, 0, wal.ErrBadMagic)

	newer := append([]byte(nil), data...)
	newer[8] = 9
	assertRefusedUntouched(t, t.TempDir(), newer, 0, wal.ErrUnsupportedVersion)
}

func TestOpenInitialisesAFileThatHoldsOnlyAPrefixOfTheHeader(t *testing.T) {
	hdr := wal.AppendHeader(nil)
	for n := 1; n < len(hdr); n++ {
		dir := t.TempDir()
		writeLog(t, dir, hdr[:n])
		s := mustOpen(t, dir)
		if !s.Recovery().Initialised {
			t.Fatalf("%d header bytes: not reported as initialised", n)
		}
		mustSet(t, s, "k", "v", 0)
		mustClose(t, s)
		s = mustOpen(t, dir)
		mustGet(t, s, "k", "v")
		mustClose(t, s)
	}
}

func TestOpenRefusesAShortFileThatIsNotAHeaderPrefix(t *testing.T) {
	assertRefusedUntouched(t, t.TempDir(), []byte("XYZ"), 0, wal.ErrBadMagic)
}

// ---------------------------------------------------------------------------
// ownership of the directory
// ---------------------------------------------------------------------------

func TestSecondOpenOfTheSameDirectoryIsRefused(t *testing.T) {
	dir := t.TempDir()
	first := mustOpen(t, dir)
	second, err := Open(fastOpts(dir))
	if second != nil || !errors.Is(err, wal.ErrLocked) {
		t.Fatalf("second Open = %v, %v; want nil and wal.ErrLocked", second, err)
	}
	mustSet(t, first, "k", "v", 0) // the owner is unaffected
	mustClose(t, first)

	third := mustOpen(t, dir) // and the directory is free again after Close
	mustGet(t, third, "k", "v")
	mustClose(t, third)
}

func TestOpenDoesNotTouchTheLogWhenAnotherProcessOwnsTheDirectory(t *testing.T) {
	dir := t.TempDir()
	data, starts := buildLogFile(t, sampleLog())
	torn := data[:starts[4]+6] // an incomplete tail that Open would normally repair
	writeLog(t, dir, torn)

	owner, err := wal.LockDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if s, err := Open(fastOpts(dir)); s != nil || !errors.Is(err, wal.ErrLocked) {
		t.Fatalf("Open = %v, %v; want wal.ErrLocked", s, err)
	}
	if got := fileBytes(t, dir); !bytes.Equal(got, torn) {
		t.Fatal("a refused Open must not modify the log")
	}
	owner.Unlock()
}

// ---------------------------------------------------------------------------
// configuration and Close
// ---------------------------------------------------------------------------

func TestOpenValidatesOptionsBeforeTouchingAnyFile(t *testing.T) {
	if _, err := Open(Options{}); err == nil {
		t.Fatal("empty Dir must be rejected")
	}
	dir := t.TempDir()
	data, starts := buildLogFile(t, sampleLog())
	torn := data[:starts[4]+6]
	writeLog(t, dir, torn)
	for name, opts := range map[string]Options{
		"interval policy without an interval": {Dir: dir, Policy: wal.SyncInterval},
		"unknown policy":                      {Dir: dir, Policy: wal.SyncPolicy(99)},
	} {
		if s, err := Open(opts); s != nil || !errors.Is(err, wal.ErrInvalidOptions) {
			t.Fatalf("%s: got %v, %v", name, s, err)
		}
		if got := fileBytes(t, dir); !bytes.Equal(got, torn) {
			t.Fatalf("%s: the log was modified although the configuration was invalid", name)
		}
	}
	assertDirFree(t, dir)
}

func TestDefaultPolicyIsAlwaysAndIntervalPolicyIsHonoured(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(Options{Dir: dir}) // zero Policy
	if err != nil {
		t.Fatal(err)
	}
	mustSet(t, s, "k", "v", 0)
	mustClose(t, s)

	dir2 := t.TempDir()
	s2, err := Open(Options{Dir: dir2, Policy: wal.SyncInterval, Interval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	mustSet(t, s2, "k", "v", 0)
	mustClose(t, s2) // Close performs the final sync under the interval policy
	for _, d := range []string{dir, dir2} {
		s := mustOpen(t, d)
		mustGet(t, s, "k", "v")
		mustClose(t, s)
	}
}

func TestCloseIsIdempotentAndStopsWrites(t *testing.T) {
	s := mustOpen(t, t.TempDir())
	mustSet(t, s, "k", "v", 0)
	mustClose(t, s)
	mustClose(t, s)
	if err := s.Set("k2", []byte("v"), 0); !errors.Is(err, wal.ErrClosed) {
		t.Fatalf("Set after Close = %v, want wal.ErrClosed", err)
	}
	mustMiss(t, s, "k2")
}

func TestCloseOfAnInMemoryStoreIsANoOp(t *testing.T) {
	s := New()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if rec := s.Recovery(); rec != (Recovery{}) {
		t.Fatalf("Recovery of an in-memory store = %+v", rec)
	}
}

// Everything the store acknowledged is in the log, in order.
func TestAcknowledgedWritesAreInTheLogFile(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	mustSet(t, s, "a", "1", 0)
	mustSet(t, s, "b", "2", time.Hour)
	if _, err := s.Delete("a"); err != nil {
		t.Fatal(err)
	}
	mustClose(t, s)

	f, err := os.Open(logPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var got []wal.Record
	if _, err := wal.Replay(f, func(r wal.Record) error { got = append(got, r); return nil }); err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || got[0].Key != "a" || got[1].Key != "b" || got[1].ExpiresAt == 0 || got[2].Op != wal.OpDelete {
		t.Fatalf("log contents = %+v", got)
	}
}

// ---------------------------------------------------------------------------
// failure injection on every file operation
// ---------------------------------------------------------------------------

type faultFile struct {
	*os.File
	mu                                                       sync.Mutex
	seeks                                                    int
	failSeekOn                                               int
	lieAboutEnd                                              bool
	failTruncate, failSync, failWrite, shortWrite, failClose bool
	closed                                                   int

	// Optional probe: when dir is set, Sync and Close record whether the data
	// directory had already been released by the time they were called.
	dir         string
	freeAtSync  bool
	freeAtClose bool
}

// dirFree reports whether the directory lock is currently available.
func dirFree(dir string) bool {
	l, err := wal.LockDir(dir)
	if err != nil {
		return false
	}
	l.Unlock()
	return true
}

func (f *faultFile) Seek(off int64, whence int) (int64, error) {
	f.mu.Lock()
	f.seeks++
	n := f.seeks
	f.mu.Unlock()
	if n == f.failSeekOn {
		return 0, errFault
	}
	pos, err := f.File.Seek(off, whence)
	if f.lieAboutEnd && whence == io.SeekEnd && n > 2 {
		pos += 7
	}
	return pos, err
}
func (f *faultFile) Truncate(size int64) error {
	if f.failTruncate {
		return errFault
	}
	return f.File.Truncate(size)
}
func (f *faultFile) Sync() error {
	if f.dir != "" && dirFree(f.dir) {
		f.freeAtSync = true
	}
	if f.failSync {
		return errFault
	}
	return f.File.Sync()
}
func (f *faultFile) Write(p []byte) (int, error) {
	switch {
	case f.failWrite:
		return 0, errFault
	case f.shortWrite:
		n, _ := f.File.Write(p[:len(p)/2])
		return n, nil
	}
	return f.File.Write(p)
}
func (f *faultFile) Close() error {
	if f.dir != "" && dirFree(f.dir) {
		f.freeAtClose = true
	}
	f.mu.Lock()
	f.closed++
	f.mu.Unlock()
	err := f.File.Close()
	if f.failClose {
		return errFault
	}
	return err
}

func faultDeps(configure func(*faultFile), out **faultFile) deps {
	d := realDeps()
	d.openFile = func(path string) (file, error) {
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
		if err != nil {
			return nil, err
		}
		ff := &faultFile{File: f}
		configure(ff)
		if out != nil {
			*out = ff
		}
		return ff, nil
	}
	return d
}

// A failure at any step must (1) be reported, (2) release the directory and
// close the file, (3) leave a log from which the next, healthy Open recovers
// the right state. That last property is what "safe to run repeatedly" means.
func TestFailureOfAnyFileOperationIsSafeToRecoverFrom(t *testing.T) {
	data, starts := buildLogFile(t, sampleLog())
	scenarios := map[string][]byte{
		"valid log":      data,
		"torn tail":      data[:starts[4]+6],
		"zero tail":      append(append([]byte(nil), data...), make([]byte, 25)...),
		"empty file":     {},
		"partial header": wal.AppendHeader(nil)[:4],
	}
	want := map[string]map[string]string{
		"valid log":      {"a": "3", "c": "4"},
		"torn tail":      {"a": "3"},
		"zero tail":      {"a": "3", "c": "4"},
		"empty file":     {},
		"partial header": {},
	}
	faults := map[string]func(*faultFile){
		"truncate fails":  func(f *faultFile) { f.failTruncate = true },
		"sync fails":      func(f *faultFile) { f.failSync = true },
		"write fails":     func(f *faultFile) { f.failWrite = true },
		"short write":     func(f *faultFile) { f.shortWrite = true },
		"wrong file size": func(f *faultFile) { f.lieAboutEnd = true },
	}
	for n := 1; n <= 8; n++ {
		n := n
		faults[fmt.Sprintf("seek #%d fails", n)] = func(f *faultFile) { f.failSeekOn = n }
	}

	// What each deterministic fault must do. A fault on an operation the scenario
	// never performs must be harmless; one on an operation it does perform must
	// fail Open with a message that names the step. (Seek faults vary by path and
	// are only required to be safe.)
	mustFail := map[string]string{}
	mustSucceed := map[string]bool{}
	for _, sc := range []string{"empty file", "partial header"} {
		mustFail[sc+"/truncate fails"] = "initialising"
		mustFail[sc+"/sync fails"] = "syncing"
		mustFail[sc+"/write fails"] = "writing the header"
		mustFail[sc+"/short write"] = "writing the header"
		mustFail[sc+"/wrong file size"] = "after recovery"
	}
	for _, sc := range []string{"torn tail", "zero tail"} {
		mustFail[sc+"/truncate fails"] = "incomplete tail"
		mustFail[sc+"/sync fails"] = "after removing the incomplete tail"
		mustFail[sc+"/wrong file size"] = "after recovery"
		mustSucceed[sc+"/write fails"] = true
		mustSucceed[sc+"/short write"] = true
	}
	mustFail["valid log/wrong file size"] = "after recovery"
	for _, f := range []string{"truncate fails", "sync fails", "write fails", "short write"} {
		mustSucceed["valid log/"+f] = true
	}

	for sname, original := range scenarios {
		for fname, configure := range faults {
			t.Run(sname+"/"+fname, func(t *testing.T) {
				key := sname + "/" + fname
				dir := t.TempDir()
				writeLog(t, dir, original)
				var ff *faultFile
				s, err := open(fastOpts(dir), faultDeps(configure, &ff))
				if msg, ok := mustFail[key]; ok {
					if err == nil {
						t.Fatalf("Open succeeded although the injected fault must make it fail (%q)", msg)
					}
					if !strings.Contains(err.Error(), msg) {
						t.Fatalf("error %q should mention %q", err, msg)
					}
				}
				if mustSucceed[key] && err != nil {
					t.Fatalf("Open failed although this fault cannot apply to this scenario: %v", err)
				}
				if err != nil {
					if s != nil {
						t.Fatal("a failed Open returned a store")
					}
					if ff.closed == 0 {
						t.Fatal("the log file was not closed after a failed Open")
					}
					assertDirFree(t, dir)
				} else {
					mustClose(t, s) // this fault did not apply to this scenario
				}
				s2 := mustOpen(t, dir) // the next, healthy Open must recover correctly
				assertState(t, s2, want[sname])
				mustClose(t, s2)
			})
		}
	}
}

func TestFailedDirectorySyncOnCreationFailsOpenAndIsRecoverable(t *testing.T) {
	dir := t.TempDir()
	d := realDeps()
	d.syncDir = func(string) error { return errFault }
	if s, err := open(fastOpts(dir), d); s != nil || !errors.Is(err, errFault) {
		t.Fatalf("got %v, %v", s, err)
	}
	assertDirFree(t, dir)
	s := mustOpen(t, dir) // the header was written but the entry was not confirmed durable: start over cleanly
	mustSet(t, s, "k", "v", 0)
	mustClose(t, s)
	s = mustOpen(t, dir)
	mustGet(t, s, "k", "v")
	mustClose(t, s)
}

func TestDirectoryIsSyncedOnlyWhenTheLogIsCreated(t *testing.T) {
	var calls int
	d := realDeps()
	d.syncDir = func(dir string) error { calls++; return wal.SyncDir(dir) }
	dir := t.TempDir()
	for i := 0; i < 3; i++ {
		s, err := open(fastOpts(dir), d)
		if err != nil {
			t.Fatal(err)
		}
		s.Close()
	}
	if calls != 1 {
		t.Fatalf("directory synced %d times over 3 opens, want once (at creation)", calls)
	}
}

func TestOpenFailsCleanlyWhenTheLogPathIsADirectory(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(logPath(dir), 0o755); err != nil {
		t.Fatal(err)
	}
	if s, err := Open(fastOpts(dir)); s != nil || err == nil {
		t.Fatalf("got %v, %v", s, err)
	}
	assertDirFree(t, dir)
}

func TestOpenFailsCleanlyWhenTheDataDirectoryCannotBeCreated(t *testing.T) {
	blocker := filepath.Join(t.TempDir(), "a-file")
	if err := os.WriteFile(blocker, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if s, err := Open(fastOpts(filepath.Join(blocker, "sub"))); s != nil || err == nil {
		t.Fatalf("got %v, %v", s, err)
	}
}

func TestCloseErrorIsReportedAndTheDirectoryStillReleased(t *testing.T) {
	dir := t.TempDir()
	s, err := open(fastOpts(dir), faultDeps(func(f *faultFile) { f.failClose = true }, nil))
	if err != nil {
		t.Fatal(err)
	}
	first := s.Close()
	if !errors.Is(first, errFault) {
		t.Fatalf("Close = %v, want the file's close error", first)
	}
	if again := s.Close(); again != first {
		t.Fatalf("second Close = %v, want the identical result", again)
	}
	assertDirFree(t, dir)
}

// The directory must stay locked until the log has been synced and closed:
// otherwise another process could open the log while the final sync is still
// pending.
func TestCloseKeepsTheDirectoryLockedUntilTheLogIsClosed(t *testing.T) {
	for _, policy := range []wal.SyncPolicy{wal.SyncAlways, wal.SyncInterval, wal.SyncNone} {
		t.Run(policy.String(), func(t *testing.T) {
			dir := t.TempDir()
			var ff *faultFile
			d := faultDeps(func(f *faultFile) { f.dir = dir }, &ff)
			s, err := open(Options{Dir: dir, Policy: policy, Interval: time.Hour}, d)
			if err != nil {
				t.Fatal(err)
			}
			ff.freeAtSync, ff.freeAtClose = false, false // ignore the creation-time syncs
			mustSet(t, s, "k", "v", 0)
			mustClose(t, s)
			if ff.freeAtClose {
				t.Fatal("the directory was released before the log file was closed")
			}
			if ff.freeAtSync && policy == wal.SyncInterval {
				t.Fatal("the directory was released before the final sync")
			}
			assertDirFree(t, dir)
		})
	}
}

func TestDefaultPolicyIsSyncAlways(t *testing.T) {
	if got := (Options{}).walOptions().Policy; got != wal.SyncAlways {
		t.Fatalf("default policy = %v, want always", got)
	}
	o := Options{Policy: wal.SyncInterval, Interval: time.Second}.walOptions()
	if o.Policy != wal.SyncInterval || o.Interval != time.Second {
		t.Fatalf("explicit options were changed: %+v", o)
	}
}
