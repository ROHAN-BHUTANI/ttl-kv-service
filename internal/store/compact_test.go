package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ROHAN-BHUTANI/ttl-kv-service/internal/wal"
)

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

// snap returns the live contents of s (expired entries excluded) as key -> value.
func snap(s *Store) map[string]string {
	now := s.now()
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := map[string]string{}
	for k, e := range s.data {
		if !e.expired(now) {
			out[k] = string(e.value)
		}
	}
	return out
}

func mustSetK(t *testing.T, s *Store, k, v string) {
	t.Helper()
	if err := s.Set(k, []byte(v), 0); err != nil {
		t.Fatal(err)
	}
}

func mustDelK(t *testing.T, s *Store, k string) {
	t.Helper()
	if _, err := s.Delete(k); err != nil {
		t.Fatal(err)
	}
}

func tmpPath(dir string) string { return logPath(dir) + tmpSuffix }

func exists(path string) bool { _, err := os.Stat(path); return err == nil }

// writerSize is the size the store believes its log has.
func writerSize(s *Store) int64 { return s.p.cur.Load().Size() }

// churn leaves a log full of history: n keys overwritten rounds times, half
// deleted. Live state is returned.
func churn(t *testing.T, s *Store, n, rounds int) map[string]string {
	t.Helper()
	want := map[string]string{}
	for r := 0; r < rounds; r++ {
		for i := 0; i < n; i++ {
			k, v := fmt.Sprintf("key-%03d", i), fmt.Sprintf("value-%d-%d", i, r)
			mustSetK(t, s, k, v)
			want[k] = v
		}
	}
	for i := 0; i < n; i += 2 {
		k := fmt.Sprintf("key-%03d", i)
		mustDelK(t, s, k)
		delete(want, k)
	}
	return want
}

func equalState(t *testing.T, what string, got, want map[string]string) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s: state differs\n got %d keys: %v\nwant %d keys: %v", what, len(got), got, len(want), want)
	}
}

// reopenState closes s and returns the state a fresh Open recovers.
func reopenState(t *testing.T, s *Store, dir string) map[string]string {
	t.Helper()
	mustClose(t, s)
	r := mustOpen(t, dir)
	defer mustClose(t, r)
	return snap(r)
}

// ---------------------------------------------------------------------------
// the compacted log
// ---------------------------------------------------------------------------

func TestCompactShrinksTheLogToTheLiveStateAndKeepsEveryKey(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	want := churn(t, s, 40, 10)
	before := int64(len(fileBytes(t, dir)))

	res, err := s.Compact()
	if err != nil {
		t.Fatal(err)
	}
	after := fileBytes(t, dir)
	if res.BytesBefore != before || res.BytesAfter != int64(len(after)) || res.Records != len(want) {
		t.Fatalf("result %+v; file was %d, is %d, live keys %d", res, before, len(after), len(want))
	}
	if int64(len(after)) >= before/5 {
		t.Fatalf("log only shrank from %d to %d bytes", before, len(after))
	}
	if got := decodeLog(t, after); len(got) != len(want) {
		t.Fatalf("compacted log holds %d records, want one per live key (%d)", len(got), len(want))
	}
	if got := estimateCompactedSize(s.data); got != int64(len(after)) {
		t.Fatalf("estimateCompactedSize = %d, real compacted size = %d (the trigger baseline is wrong)", got, len(after))
	}
	equalState(t, "memory after compaction", snap(s), want)
	if exists(tmpPath(dir)) {
		t.Fatal("the temporary file was left behind")
	}
	equalState(t, "recovered", reopenState(t, s, dir), want)
}

func TestCompactOfAnEmptyStoreLeavesAValidHeaderOnlyLog(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	mustSetK(t, s, "a", "1")
	mustDelK(t, s, "a")
	res, err := s.Compact()
	if err != nil || res.BytesAfter != int64(wal.HeaderSize) || res.Records != 0 {
		t.Fatalf("%+v, %v", res, err)
	}
	mustSetK(t, s, "b", "2")
	equalState(t, "recovered", reopenState(t, s, dir), map[string]string{"b": "2"})
}

// Values larger than the write buffer exercise the mid-snapshot flush.
func TestCompactWritesMoreThanOneBufferOfData(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	want := map[string]string{}
	for i := 0; i < 6; i++ {
		k, v := fmt.Sprint("big", i), string(bytes.Repeat([]byte{byte('a' + i)}, 600_000))
		mustSetK(t, s, k, v)
		want[k] = v
	}
	res, err := s.Compact()
	if err != nil || res.Records != 6 || res.BytesAfter != int64(len(fileBytes(t, dir))) || res.BytesAfter < 3_600_000 {
		t.Fatalf("%+v, %v", res, err)
	}
	equalState(t, "recovered", reopenState(t, s, dir), want)
}

func TestWritesAfterACompactionAreLoggedAndRecovered(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	want := churn(t, s, 10, 3)
	if _, err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	mustSetK(t, s, "after", "1")
	want["after"] = "1"
	mustDelK(t, s, "key-001")
	delete(want, "key-001")
	if got, onDisk := writerSize(s), int64(len(fileBytes(t, dir))); got != onDisk {
		t.Fatalf("the writer thinks the log is %d bytes, the file is %d", got, onDisk)
	}
	equalState(t, "recovered", reopenState(t, s, dir), want)
}

func TestSizeAccountingTracksTheFileAcrossCompactionsAndRestarts(t *testing.T) {
	dir := t.TempDir()
	for round := 0; round < 3; round++ {
		s := mustOpen(t, dir)
		if got, onDisk := writerSize(s), int64(len(fileBytes(t, dir))); got != onDisk {
			t.Fatalf("round %d after open: writer %d, file %d", round, got, onDisk)
		}
		churn(t, s, 12, 2)
		if _, err := s.Compact(); err != nil {
			t.Fatal(err)
		}
		mustSetK(t, s, "x", fmt.Sprint(round))
		if got, onDisk := writerSize(s), int64(len(fileBytes(t, dir))); got != onDisk {
			t.Fatalf("round %d after compact: writer %d, file %d", round, got, onDisk)
		}
		mustClose(t, s)
	}
}

// ---------------------------------------------------------------------------
// expiry
// ---------------------------------------------------------------------------

func TestCompactKeepsAbsoluteExpiryAndDropsExpiredKeys(t *testing.T) {
	dir := t.TempDir()
	clk := newFakeClock(time.Unix(1_700_000_000, 0))
	s := openAt(t, dir, clockDeps(clk))
	if err := s.Set("soon", []byte("1"), 10*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := s.Set("later", []byte("2"), time.Hour); err != nil {
		t.Fatal(err)
	}
	mustSetK(t, s, "forever", "3")
	if err := s.Set("gone", []byte("4"), 2*time.Second); err != nil {
		t.Fatal(err)
	}
	clk.advance(5 * time.Second) // "gone" has expired; "soon" has 5s left

	res, err := s.Compact()
	if err != nil || res.Records != 3 {
		t.Fatalf("%+v, %v; want 3 records (the expired key is dropped)", res, err)
	}
	mustClose(t, s)

	// 7s later "soon" (deadline +10s from the start) is expired even though the
	// compaction happened at +5s: its deadline was not extended.
	clk.advance(7 * time.Second)
	r := openAt(t, dir, clockDeps(clk))
	defer mustClose(t, r)
	equalState(t, "after restart at +12s", snap(r), map[string]string{"later": "2", "forever": "3"})
}

// ---------------------------------------------------------------------------
// crash at every step
// ---------------------------------------------------------------------------

// copyLogFiles captures the files a crash would leave behind. LOCK is skipped:
// it is a lock file and holds no data.
func copyLogFiles(t *testing.T, from, to string) {
	t.Helper()
	for _, name := range []string{logFileName, logFileName + tmpSuffix} {
		b, err := os.ReadFile(filepath.Join(from, name))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(to, name), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// A process can die between any two steps of a compaction. The disk state at
// each of those points must recover to exactly the state before it, with no
// stale temporary file.
func TestACrashAtEveryStepOfACompactionRecoversTheSameState(t *testing.T) {
	dir := t.TempDir()
	d := realDeps()
	snaps := map[string]string{}
	var order []string
	d.step = func(name string) {
		to := t.TempDir()
		copyLogFiles(t, dir, to)
		snaps[name] = to
		order = append(order, name)
	}
	s, err := open(fastOpts(dir), d)
	if err != nil {
		t.Fatal(err)
	}
	want := churn(t, s, 30, 5)
	if _, err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	mustClose(t, s)

	wantOrder := []string{"tmp-created", "tmp-written", "tmp-synced", "old-closed", "renamed", "dir-synced", "reopened"}
	if !reflect.DeepEqual(order, wantOrder) {
		t.Fatalf("steps = %v, want %v", order, wantOrder)
	}
	hasTmp := map[string]bool{"tmp-created": true, "tmp-written": true, "tmp-synced": true, "old-closed": true}
	for _, name := range wantOrder {
		to := snaps[name]
		if got := exists(filepath.Join(to, logFileName+tmpSuffix)); got != hasTmp[name] {
			t.Fatalf("crash after %q: temporary file present = %v, want %v", name, got, hasTmp[name])
		}
		r := mustOpen(t, to)
		if !reflect.DeepEqual(snap(r), want) {
			t.Fatalf("crash after %q: recovered %v, want %v", name, snap(r), want)
		}
		if exists(tmpPath(to)) {
			t.Fatalf("crash after %q: recovery left the temporary file", name)
		}
		// The recovered store is fully usable, and compacts again.
		mustSetK(t, r, "post-crash", name)
		if _, err := r.Compact(); err != nil {
			t.Fatalf("crash after %q: compacting the recovered store: %v", name, err)
		}
		mustClose(t, r)
	}
}

// A leftover temporary file is not a log, whatever it contains.
func TestOpenDiscardsAStaleCompactionFileWithoutReplayingIt(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	mustSetK(t, s, "real", "1")
	mustClose(t, s)
	ghost, _ := buildLogFile(t, []wal.Record{set("ghost", "x")})
	if err := os.WriteFile(tmpPath(dir), ghost, 0o644); err != nil {
		t.Fatal(err)
	}
	r := mustOpen(t, dir)
	defer mustClose(t, r)
	equalState(t, "recovered", snap(r), map[string]string{"real": "1"})
	if exists(tmpPath(dir)) {
		t.Fatal("the stale temporary file was not removed")
	}
}

func TestOpenFailsCleanlyWhenAStaleCompactionFileCannotBeRemoved(t *testing.T) {
	dir := t.TempDir()
	d := realDeps()
	d.remove = func(string) error { return errFault }
	if s, err := open(fastOpts(dir), d); s != nil || err == nil {
		t.Fatalf("Open = %v, %v; want a failure", s, err)
	}
	assertDirFree(t, dir)
}

// ---------------------------------------------------------------------------
// fault injection
// ---------------------------------------------------------------------------

// cfile is an *os.File with switchable failures. A failing Close still closes
// the real file so that tests do not leak handles.
type cfile struct {
	*os.File
	failWrite, failSync, failClose bool
}

func (f *cfile) Write(p []byte) (int, error) {
	if f.failWrite {
		return 0, errFault
	}
	return f.File.Write(p)
}
func (f *cfile) Sync() error {
	if f.failSync {
		return errFault
	}
	return f.File.Sync()
}
func (f *cfile) Close() error {
	err := f.File.Close()
	if f.failClose {
		return errFault
	}
	return err
}

// faults configures which compaction operation fails.
type faults struct {
	tmp         func(*cfile) // applied to the compaction file
	failTmpOpen bool         // creating the compaction file fails
	failRename  bool
	failSyncDir bool // fails only once armed, so that Open itself succeeds
	failReopen  bool // the second open of the log path (the reopen) fails
	oldLogClose bool // closing the old log file fails

	armed     bool
	pathOpens int
}

func (fl *faults) deps() deps {
	d := realDeps()
	d.openFile = func(path string) (file, error) {
		isTmp := filepath.Ext(path) == tmpSuffix
		if isTmp && fl.failTmpOpen {
			return nil, errFault
		}
		if !isTmp {
			fl.pathOpens++
		}
		if !isTmp && fl.pathOpens == 2 && fl.failReopen {
			return nil, errFault
		}
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
		if err != nil {
			return nil, err
		}
		cf := &cfile{File: f}
		if isTmp && fl.tmp != nil {
			fl.tmp(cf)
		}
		if !isTmp && fl.pathOpens == 1 {
			cf.failClose = fl.oldLogClose
		}
		return cf, nil
	}
	if fl.failRename {
		d.rename = func(string, string) error { return errFault }
	}
	if fl.failSyncDir {
		d.syncDir = func(string) error {
			if fl.armed {
				return errFault
			}
			return nil
		}
	}
	return d
}

type outcome int

const (
	// stillWritable: compaction failed, the log is unchanged or equivalent and the
	// store carries on accepting writes.
	stillWritable outcome = iota
	// permanentlyFailed: writes are refused and LogFailure reports it; reads work.
	permanentlyFailed
)

func TestEveryFailedCompactionOperationLeavesARecoverableStore(t *testing.T) {
	cases := []struct {
		name     string
		f        faults
		want     outcome
		closeErr bool // Close reports the failure (the old log file could not be closed)
	}{
		{"cannot create the compaction file", faults{failTmpOpen: true}, stillWritable, false},
		{"write to the compaction file fails", faults{tmp: func(f *cfile) { f.failWrite = true }}, stillWritable, false},
		{"sync of the compaction file fails", faults{tmp: func(f *cfile) { f.failSync = true }}, stillWritable, false},
		{"close of the compaction file fails", faults{tmp: func(f *cfile) { f.failClose = true }}, stillWritable, false},
		{"closing the old log fails", faults{oldLogClose: true}, permanentlyFailed, true},
		{"the rename fails", faults{failRename: true}, stillWritable, false},
		{"the directory sync fails", faults{failSyncDir: true}, stillWritable, false},
		{"reopening the log fails", faults{failReopen: true}, permanentlyFailed, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			fl := tc.f
			s, err := open(fastOpts(dir), fl.deps())
			if err != nil {
				t.Fatal(err)
			}
			fl.armed = true
			want := churn(t, s, 20, 4)
			sizeBefore := int64(len(fileBytes(t, dir)))

			res, err := s.Compact()
			if err == nil || res != (CompactionResult{}) {
				t.Fatalf("Compact = %+v, %v; want a failure and an empty result", res, err)
			}
			if exists(tmpPath(dir)) {
				t.Fatal("the temporary file was left behind")
			}
			equalState(t, "memory after the failure", snap(s), want) // reads always keep working

			switch tc.want {
			case stillWritable:
				if s.LogFailure() != nil {
					t.Fatalf("a failed compaction must not fail the log: %v", s.LogFailure())
				}
				mustSetK(t, s, "after", "ok")
				want["after"] = "ok"
				if got, onDisk := writerSize(s), int64(len(fileBytes(t, dir))); got != onDisk {
					t.Fatalf("writer size %d, file %d", got, onDisk)
				}
				if tc.name != "the directory sync fails" && int64(len(fileBytes(t, dir))) < sizeBefore {
					t.Fatal("the log shrank although the replace failed")
				}
			case permanentlyFailed:
				if s.LogFailure() == nil {
					t.Fatal("LogFailure should report the permanent failure")
				}
				if err := s.Set("after", []byte("no"), 0); err == nil {
					t.Fatal("a write was accepted by a store whose log is unusable")
				}
				if _, err := s.Delete("key-001"); err == nil {
					t.Fatal("a delete was accepted by a store whose log is unusable")
				}
				if _, err := s.Compact(); err == nil {
					t.Fatal("compaction must not run on a failed log")
				}
			}
			// Whatever happened, a healthy restart recovers every acknowledged write.
			if err := s.Close(); (err != nil) != tc.closeErr { // the directory must be released regardless
				t.Fatalf("Close = %v, want an error: %v", err, tc.closeErr)
			}
			assertDirFree(t, dir)
			r := mustOpen(t, dir)
			defer mustClose(t, r)
			equalState(t, "recovered", snap(r), want)
			if exists(tmpPath(dir)) {
				t.Fatal("recovery left the temporary file")
			}
		})
	}
}

// Compaction must not paper over a writer that has already failed.
func TestCompactRefusesAFailedLogAndTouchesNothing(t *testing.T) {
	dir := t.TempDir()
	var logFile *cfile
	d := realDeps()
	d.openFile = func(path string) (file, error) {
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
		if err != nil {
			return nil, err
		}
		cf := &cfile{File: f}
		if filepath.Ext(path) != tmpSuffix {
			logFile = cf
		}
		return cf, nil
	}
	s, err := open(fastOpts(dir), d)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	mustSetK(t, s, "a", "1")
	logFile.failWrite = true
	if err := s.Set("b", []byte("2"), 0); err == nil {
		t.Fatal("the failing write was accepted")
	}
	logFile.failWrite = false
	before := fileBytes(t, dir)
	if _, err := s.Compact(); err == nil {
		t.Fatal("Compact ran on a failed log")
	}
	if !bytes.Equal(before, fileBytes(t, dir)) || exists(tmpPath(dir)) {
		t.Fatal("a refused compaction changed the disk")
	}
	if s.LogFailure() == nil {
		t.Fatal("the original failure must still be reported")
	}
}

// ---------------------------------------------------------------------------
// concurrency
// ---------------------------------------------------------------------------

func TestReadsAreNotBlockedAndWritesAreNotLostDuringACompaction(t *testing.T) {
	dir := t.TempDir()
	reached, release := make(chan struct{}), make(chan struct{})
	d := realDeps()
	d.step = func(name string) {
		if name == "tmp-written" {
			close(reached)
			<-release
		}
	}
	s, err := open(fastOpts(dir), d)
	if err != nil {
		t.Fatal(err)
	}
	mustSetK(t, s, "k", "before")

	compacted := make(chan error, 1)
	go func() { _, err := s.Compact(); compacted <- err }()
	<-reached // the compaction now holds the write lock and is mid-snapshot

	within(t, "Get during a compaction", func() { mustGet(t, s, "k", "before") })

	setDone := make(chan error, 1)
	go func() { setDone <- s.Set("k", []byte("during"), 0) }()
	delDone := make(chan error, 1)
	go func() { _, err := s.Delete("absent"); delDone <- err }()

	close(release)
	if err := <-compacted; err != nil {
		t.Fatal(err)
	}
	if err := <-setDone; err != nil {
		t.Fatal(err)
	}
	if err := <-delDone; err != nil {
		t.Fatal(err)
	}
	// The write that waited for the compaction is in the new log, after it.
	mustGet(t, s, "k", "during")
	equalState(t, "recovered", reopenState(t, s, dir), map[string]string{"k": "during"})
}

func TestCloseWaitsForARunningCompactionAndThenCompactIsRefused(t *testing.T) {
	dir := t.TempDir()
	reached, release := make(chan struct{}), make(chan struct{})
	d := realDeps()
	d.step = func(name string) {
		if name == "tmp-created" {
			close(reached)
			<-release
		}
	}
	s, err := open(fastOpts(dir), d)
	if err != nil {
		t.Fatal(err)
	}
	mustSetK(t, s, "k", "v")
	compacted := make(chan error, 1)
	go func() { _, err := s.Compact(); compacted <- err }()
	<-reached
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()

	close(release)
	if err := <-compacted; err != nil {
		t.Fatalf("the compaction must finish before Close takes effect: %v", err)
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	assertDirFree(t, dir)
	if _, err := s.Compact(); err != ErrStoreClosed {
		t.Fatalf("Compact after Close = %v, want ErrStoreClosed", err)
	}
	if err := s.Set("x", []byte("y"), 0); err == nil {
		t.Fatal("Set after Close succeeded")
	}
	equalState(t, "recovered", func() map[string]string { r := mustOpen(t, dir); defer mustClose(t, r); return snap(r) }(), map[string]string{"k": "v"})
}

// Several writers, each owning its own keys, race with repeated compactions.
// Every acknowledged operation must survive, and nothing else may appear.
func TestConcurrentWritersAndCompactionsLoseNothing(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	const writers, ops = 6, 400
	var wg sync.WaitGroup
	models := make([]map[string]string, writers)
	for w := 0; w < writers; w++ {
		models[w] = map[string]string{}
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(w)))
			for i := 0; i < ops; i++ {
				k := fmt.Sprintf("w%d-k%d", w, rng.Intn(15))
				if rng.Intn(4) == 0 {
					if _, err := s.Delete(k); err != nil {
						t.Error(err)
						return
					}
					delete(models[w], k)
				} else {
					v := fmt.Sprint(w, "-", i)
					if err := s.Set(k, []byte(v), 0); err != nil {
						t.Error(err)
						return
					}
					models[w][k] = v
				}
			}
		}(w)
	}
	stop := make(chan struct{})
	var compactions atomic.Int32
	var cwg sync.WaitGroup
	for c := 0; c < 2; c++ {
		cwg.Add(1)
		go func() {
			defer cwg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := s.Compact(); err != nil {
					t.Error(err)
					return
				}
				compactions.Add(1)
			}
		}()
	}
	wg.Wait()
	close(stop)
	cwg.Wait()
	if compactions.Load() == 0 {
		t.Fatal("no compaction ran during the test")
	}
	want := map[string]string{}
	for _, m := range models {
		for k, v := range m {
			want[k] = v
		}
	}
	equalState(t, "memory", snap(s), want)
	if got, onDisk := writerSize(s), int64(len(fileBytes(t, dir))); got != onDisk {
		t.Fatalf("writer size %d, file %d", got, onDisk)
	}
	equalState(t, "recovered", reopenState(t, s, dir), want)
}

// ---------------------------------------------------------------------------
// the trigger
// ---------------------------------------------------------------------------

func TestCompactionNeedsAPersistentStore(t *testing.T) {
	if _, err := New().Compact(); err != ErrNotPersistent {
		t.Fatalf("Compact = %v, want ErrNotPersistent", err)
	}
	if _, ran, err := New().CompactIfNeeded(); ran || err != ErrNotPersistent {
		t.Fatalf("CompactIfNeeded = %v, %v", ran, err)
	}
}

func TestCompactIfNeededIsDisabledWhenCompactBytesIsZero(t *testing.T) {
	s := mustOpen(t, t.TempDir())
	defer mustClose(t, s)
	churn(t, s, 20, 20)
	if _, ran, err := s.CompactIfNeeded(); ran || err != nil {
		t.Fatalf("ran = %v, err = %v; want it disabled", ran, err)
	}
}

func TestCompactIfNeededWaitsForTheThresholdThenRuns(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(Options{Dir: dir, Policy: wal.SyncNone, CompactBytes: 4000})
	if err != nil {
		t.Fatal(err)
	}
	defer mustClose(t, s)
	mustSetK(t, s, "a", "1")
	if _, ran, err := s.CompactIfNeeded(); ran || err != nil {
		t.Fatalf("below the threshold: ran = %v, err = %v", ran, err)
	}
	for writerSize(s) < 4000 {
		mustSetK(t, s, "a", "1234567890")
	}
	res, ran, err := s.CompactIfNeeded()
	if !ran || err != nil || res.BytesAfter >= res.BytesBefore {
		t.Fatalf("at the threshold: %+v, ran = %v, err = %v", res, ran, err)
	}
}

// When the live data alone is bigger than CompactBytes the trigger must not fire
// on every check: it waits until the log has doubled.
func TestCompactIfNeededDoesNotThrashWhenLiveDataExceedsTheThreshold(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(Options{Dir: dir, Policy: wal.SyncNone, CompactBytes: 1000})
	if err != nil {
		t.Fatal(err)
	}
	defer mustClose(t, s)
	for i := 0; i < 30; i++ { // ~30 * (25+4+100) bytes of live data, far above 1000
		mustSetK(t, s, fmt.Sprintf("k%03d", i), string(bytes.Repeat([]byte("v"), 100)))
	}
	res, ran, err := s.CompactIfNeeded()
	if !ran || err != nil {
		t.Fatalf("first compaction: %v, %v", ran, err)
	}
	live := res.BytesAfter
	for i := 0; i < 5; i++ { // a few overwrites: the log is above 1000 but below 2x live
		mustSetK(t, s, "k000", string(bytes.Repeat([]byte("w"), 100)))
		if _, ran, _ := s.CompactIfNeeded(); ran {
			t.Fatalf("compacted again with the log at %d bytes (live baseline %d): thrashing", writerSize(s), live)
		}
	}
	for writerSize(s) < 2*live {
		mustSetK(t, s, "k000", string(bytes.Repeat([]byte("x"), 100)))
	}
	if _, ran, err := s.CompactIfNeeded(); !ran || err != nil {
		t.Fatalf("the log doubled but did not compact: %v, %v", ran, err)
	}
}

func TestTheBaselineAfterOpenIsTheLiveDataNotTheBigLog(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	churn(t, s, 20, 30) // a log far bigger than its live data
	mustClose(t, s)

	r, err := Open(Options{Dir: dir, Policy: wal.SyncNone, CompactBytes: 1000})
	if err != nil {
		t.Fatal(err)
	}
	defer mustClose(t, r)
	if got, want := r.p.base.Load(), estimateCompactedSize(r.data); got != want {
		t.Fatalf("baseline = %d, want the estimated compacted size %d", got, want)
	}
	if _, ran, err := r.CompactIfNeeded(); !ran || err != nil {
		t.Fatalf("a large log with little live data must compact at once: %v, %v", ran, err)
	}
}

// ---------------------------------------------------------------------------
// the background compactor
// ---------------------------------------------------------------------------

func TestRunCompactorCompactsOnTicksReportsAndStops(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(Options{Dir: dir, Policy: wal.SyncNone, CompactBytes: 3000})
	if err != nil {
		t.Fatal(err)
	}
	defer mustClose(t, s)
	want := churn(t, s, 30, 5)

	ctx, cancel := context.WithCancel(context.Background())
	tick := make(chan time.Time)
	reports := make(chan CompactionResult, 4)
	done := make(chan struct{})
	go func() {
		s.runCompactor(ctx, tick, func(r CompactionResult, err error) {
			if err != nil {
				t.Error(err)
			}
			reports <- r
		})
		close(done)
	}()
	tick <- time.Time{}
	r := <-reports
	if r.BytesAfter >= r.BytesBefore || r.Records != len(want) {
		t.Fatalf("report %+v", r)
	}
	tick <- time.Time{} // nothing to do now: no report
	tick <- time.Time{}
	cancel()
	<-done
	if len(reports) != 0 {
		t.Fatalf("%d unexpected reports", len(reports))
	}
	equalState(t, "memory", snap(s), want)
}

func TestRunCompactorSkipsAFailedLogAndIsStoppedByContext(t *testing.T) {
	dir := t.TempDir()
	var logFile *cfile
	d := realDeps()
	d.openFile = func(path string) (file, error) {
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
		if err != nil {
			return nil, err
		}
		cf := &cfile{File: f}
		logFile = cf
		return cf, nil
	}
	s, err := open(Options{Dir: dir, Policy: wal.SyncNone, CompactBytes: 1}, d)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	mustSetK(t, s, "a", "1")
	logFile.failWrite = true
	_ = s.Set("b", []byte("2"), 0) // fails the writer
	if s.LogFailure() == nil {
		t.Fatal("setup: the log should have failed")
	}
	ctx, cancel := context.WithCancel(context.Background())
	tick := make(chan time.Time)
	done := make(chan struct{})
	go func() {
		s.runCompactor(ctx, tick, func(CompactionResult, error) { t.Error("a failed log must be skipped silently") })
		close(done)
	}()
	tick <- time.Time{}
	tick <- time.Time{}
	cancel()
	<-done
}

func TestRunCompactorWithARealTickerStopsOnCancel(t *testing.T) {
	s := mustOpen(t, t.TempDir())
	defer mustClose(t, s)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.RunCompactor(ctx, time.Hour, nil); close(done) }()
	cancel()
	within(t, "RunCompactor after cancel", func() { <-done })
}

// If the file found at the log path after the replace is not the log that was
// written (here: swapped by a misbehaving rename), the store must not carry on
// appending to it.
func TestACompactedLogThatIsNotWhatWasWrittenFailsTheLog(t *testing.T) {
	for name, content := range map[string][]byte{
		"shorter than the header": []byte("abc"),
		"a different size":        wal.AppendHeader(nil),
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			d := realDeps()
			d.rename = func(tmp, path string) error {
				if err := os.Remove(tmp); err != nil {
					return err
				}
				return os.WriteFile(path, content, 0o644)
			}
			s, err := open(fastOpts(dir), d)
			if err != nil {
				t.Fatal(err)
			}
			churn(t, s, 10, 2)
			if _, err := s.Compact(); err == nil {
				t.Fatal("Compact accepted a log that is not the one it wrote")
			}
			if s.LogFailure() == nil {
				t.Fatal("the log should be permanently failed")
			}
			if err := s.Set("x", []byte("y"), 0); err == nil {
				t.Fatal("a write was appended to an unverified log")
			}
			s.Close()
		})
	}
}

// After a failed rename the store reopens whatever is at the log path; a file
// too short to be a log must not be appended to.
func TestRepairAfterAFailedReplaceRefusesATruncatedLog(t *testing.T) {
	dir := t.TempDir()
	d := realDeps()
	d.rename = func(tmp, path string) error {
		os.Remove(tmp)
		os.WriteFile(path, []byte("abc"), 0o644)
		return errFault
	}
	s, err := open(fastOpts(dir), d)
	if err != nil {
		t.Fatal(err)
	}
	churn(t, s, 5, 2)
	if _, err := s.Compact(); err == nil || s.LogFailure() == nil {
		t.Fatalf("Compact err = %v, LogFailure = %v; want both set", err, s.LogFailure())
	}
	s.Close()
}

// A compaction file with no log beside it cannot come from a crash of this code.
// Open must not delete it and start empty.
func TestOpenRefusesACompactionFileWithoutALogAndDeletesNothing(t *testing.T) {
	dir := t.TempDir()
	snapshot, _ := buildLogFile(t, []wal.Record{set("precious", "1")})
	if err := os.WriteFile(tmpPath(dir), snapshot, 0o644); err != nil {
		t.Fatal(err)
	}
	s, err := Open(fastOpts(dir))
	if s != nil || !errors.Is(err, ErrMissingLog) {
		t.Fatalf("Open = %v, %v; want ErrMissingLog", s, err)
	}
	if got, rerr := os.ReadFile(tmpPath(dir)); rerr != nil || !bytes.Equal(got, snapshot) {
		t.Fatalf("the compaction file was touched: %v", rerr)
	}
	if exists(logPath(dir)) {
		t.Fatal("an empty log was created")
	}
	assertDirFree(t, dir)
}
