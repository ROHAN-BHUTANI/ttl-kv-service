package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"sync/atomic"
	"time"

	"github.com/ROHAN-BHUTANI/ttl-kv-service/internal/wal"
)

// tmpSuffix names the file a compaction writes next to the log. It only ever
// becomes the log through an atomic rename.
const tmpSuffix = ".tmp"

var (
	// ErrNotPersistent is returned by Compact on a store that has no log.
	ErrNotPersistent = errors.New("store: compaction needs a persistent store")
	// ErrMissingLog is returned by Open when the log is absent but a compaction
	// file is present. Open never deletes that file in this case.
	ErrMissingLog = errors.New("log file missing next to a compaction file")
	// ErrStoreClosed is returned by Compact after Close.
	ErrStoreClosed = errors.New("store: closed")
)

// CompactionResult describes one finished compaction.
type CompactionResult struct {
	BytesBefore int64         // log size before
	BytesAfter  int64         // log size after
	Records     int           // records in the compacted log (one per live key)
	Duration    time.Duration // how long writers were blocked
}

// persist is the on-disk half of a Store created by Open. It is the Store's Log:
// it forwards to whichever writer is current, which compaction replaces.
//
// cur and dead are atomic so that Err (and so readiness) never waits for a
// compaction. cur is replaced, and closed is changed, only with Store.wmu held.
type persist struct {
	dir, path    string
	wopts        wal.Options
	d            deps
	lock         *wal.DirLock
	compactBytes int64

	cur    atomic.Pointer[wal.Writer]
	dead   atomic.Pointer[error] // permanent failure that is not the writer's own
	base   atomic.Int64          // size of the log right after its last compaction
	closed bool                  // guarded by Store.wmu
}

func (p *persist) Append(r wal.Record) error {
	if e := p.dead.Load(); e != nil {
		return *e
	}
	return p.cur.Load().Append(r)
}

// Err reports the permanent failure of the log, from the writer or from a
// compaction that could not restore one.
func (p *persist) Err() error {
	if e := p.dead.Load(); e != nil {
		return *e
	}
	return p.cur.Load().Err()
}

func (p *persist) fail(err error) error {
	err = fmt.Errorf("store: log unusable after a failed compaction: %w", err)
	p.dead.CompareAndSwap(nil, &err)
	return err
}

func (p *persist) step(name string) {
	if p.d.step != nil {
		p.d.step(name)
	}
}

// needed is the automatic trigger: the log has reached CompactBytes and has at
// least doubled since the last compaction. The doubling rule stops a store whose
// live data alone exceeds CompactBytes from compacting on every check.
func (p *persist) needed(size int64) bool {
	if p.compactBytes <= 0 {
		return false
	}
	return size >= max(p.compactBytes, 2*p.base.Load())
}

// estimateCompactedSize is the size of a compacted log holding data: the header
// plus, per key, a 8-byte frame header and a Set payload of 17 bytes of fixed
// fields plus the key and value. Used for the baseline after Open.
func estimateCompactedSize(data map[string]entry) int64 {
	n := int64(wal.HeaderSize)
	for k, e := range data {
		n += 25 + int64(len(k)) + int64(len(e.value))
	}
	return n
}

// Compact rewrites the log so that it holds one Set record per live key and no
// history, shrinking it to the size of the live data.
//
// While it runs, writers wait (Set and Delete block) and readers do not. The
// new log is written to a temporary file and synced, then replaces the old one
// with an atomic rename, so a crash at any moment leaves either the old log or
// the new one at the log path, and each replays to the same state. A leftover
// temporary file is deleted by the next Open. Expiry times are absolute, so a
// key's deadline is unchanged by compaction; keys that have already expired are
// left out.
//
// A failure before the old log is closed changes nothing. A failure after that
// is repaired by reopening whatever file is at the log path; if that is not
// possible the store enters the same permanent failure as a failed write (see
// LogFailure). Compaction never repairs a log whose writer has already failed.
func (s *Store) Compact() (CompactionResult, error) {
	res, _, err := s.compact(false)
	return res, err
}

// CompactIfNeeded compacts if the log has reached Options.CompactBytes and has
// at least doubled since the last compaction, and reports whether it did.
func (s *Store) CompactIfNeeded() (CompactionResult, bool, error) {
	return s.compact(true)
}

func (s *Store) compact(onlyIfNeeded bool) (CompactionResult, bool, error) {
	if s.p == nil {
		return CompactionResult{}, false, ErrNotPersistent
	}
	s.wmu.Lock()
	defer s.wmu.Unlock()
	p := s.p
	if p.closed {
		return CompactionResult{}, false, ErrStoreClosed
	}
	if err := p.Err(); err != nil {
		return CompactionResult{}, false, fmt.Errorf("store: not compacting a failed log: %w", err)
	}
	old := p.cur.Load()
	before := old.Size()
	if onlyIfNeeded && !p.needed(before) {
		return CompactionResult{}, false, nil
	}
	start := time.Now()

	// Writers are excluded by wmu, so this is a consistent snapshot. Values are
	// immutable once stored, so sharing them is safe.
	now := s.now()
	s.mu.RLock()
	recs := make([]wal.Record, 0, len(s.data))
	for k, e := range s.data {
		if e.expired(now) {
			continue
		}
		r := wal.Record{Op: wal.OpSet, Key: k, Value: e.value}
		if !e.expiresAt.IsZero() {
			r.ExpiresAt = e.expiresAt.UnixNano()
		}
		recs = append(recs, r)
	}
	s.mu.RUnlock()

	tmp := p.path + tmpSuffix
	size, err := p.writeSnapshot(tmp, recs)
	if err != nil {
		return CompactionResult{}, false, err // the old log is untouched
	}

	if err := old.Close(); err != nil {
		// The old file's final state is unknown (a failed last sync); do not paper
		// over it by continuing with a fresh writer.
		p.d.remove(tmp)
		return CompactionResult{}, false, p.fail(fmt.Errorf("closing the old log: %w", err))
	}
	p.step("old-closed")

	if err := p.d.rename(tmp, p.path); err != nil {
		p.d.remove(tmp)
		return CompactionResult{}, false, p.recover(fmt.Errorf("replacing the log: %w", err), 0)
	}
	p.step("renamed")
	if err := p.d.syncDir(p.dir); err != nil {
		// The new log is in place; only its durability is in doubt. Either file is
		// a valid log, so carry on with the new one and report the failure.
		return CompactionResult{}, false, p.recover(fmt.Errorf("syncing the directory after the replace: %w", err), size)
	}
	p.step("dir-synced")

	w, pos, err := p.reopen()
	if err != nil {
		return CompactionResult{}, false, p.fail(err)
	}
	if pos != size {
		w.Close()
		return CompactionResult{}, false, p.fail(fmt.Errorf("the compacted log is %d bytes, expected %d", pos, size))
	}
	p.cur.Store(w)
	p.base.Store(pos)
	p.step("reopened")
	return CompactionResult{BytesBefore: before, BytesAfter: pos, Records: len(recs), Duration: time.Since(start)}, true, nil
}

// recover installs a writer on whatever file is at the log path after the old
// writer was closed but the compaction did not complete, and returns cause. If
// no writer can be installed the log is permanently failed instead. compacted is
// the size of the new log if the replace happened, else 0.
func (p *persist) recover(cause error, compacted int64) error {
	w, pos, err := p.reopen()
	if err != nil {
		return p.fail(errors.Join(cause, err))
	}
	p.cur.Store(w)
	if compacted > 0 && pos == compacted {
		p.base.Store(pos)
	}
	return fmt.Errorf("store: compaction failed (the log is intact): %w", cause)
}

// reopen opens the log path and returns a writer positioned at its end. A file
// shorter than the header is refused: appending to it would produce a log that
// recovery rejects.
func (p *persist) reopen() (*wal.Writer, int64, error) {
	f, err := p.d.openFile(p.path)
	if err != nil {
		return nil, 0, fmt.Errorf("reopening the log: %w", err)
	}
	pos, err := f.Seek(0, io.SeekEnd)
	if err == nil && pos < int64(wal.HeaderSize) {
		err = fmt.Errorf("the log is %d bytes, shorter than its header", pos)
	}
	if err != nil {
		f.Close()
		return nil, 0, fmt.Errorf("reopening the log: %w", err)
	}
	o := p.wopts
	o.InitialSize = pos
	w, err := wal.NewWriter(f, o)
	if err != nil {
		f.Close()
		return nil, 0, fmt.Errorf("reopening the log: %w", err)
	}
	return w, pos, nil
}

// snapshotChunk is how much encoded data is buffered before it is written.
const snapshotChunk = 1 << 20

// writeSnapshot writes header + recs to a fresh file at tmp, syncs and closes it,
// and returns its size. On failure tmp is removed.
func (p *persist) writeSnapshot(tmp string, recs []wal.Record) (int64, error) {
	if err := p.d.remove(tmp); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return 0, fmt.Errorf("store: removing a stale compaction file: %w", err)
	}
	f, err := p.d.openFile(tmp)
	if err != nil {
		return 0, fmt.Errorf("store: creating the compaction file: %w", err)
	}
	fail := func(what string, err error) (int64, error) {
		f.Close()
		p.d.remove(tmp)
		return 0, fmt.Errorf("store: compaction %s: %w", what, err)
	}
	p.step("tmp-created")

	var total int64
	buf := wal.AppendHeader(nil)
	flush := func() error {
		n, err := f.Write(buf)
		total += int64(n)
		if err == nil && n < len(buf) {
			err = io.ErrShortWrite
		}
		buf = buf[:0]
		return err
	}
	for _, r := range recs {
		if buf, err = wal.Append(buf, r); err != nil {
			return fail("encoding a record", err)
		}
		if len(buf) >= snapshotChunk {
			if err := flush(); err != nil {
				return fail("writing", err)
			}
		}
	}
	if err := flush(); err != nil {
		return fail("writing", err)
	}
	p.step("tmp-written")
	if err := f.Sync(); err != nil {
		return fail("syncing", err)
	}
	if err := f.Close(); err != nil {
		p.d.remove(tmp)
		return 0, fmt.Errorf("store: compaction closing the new log: %w", err)
	}
	p.step("tmp-synced")
	return total, nil
}

// RunCompactor calls CompactIfNeeded every interval until ctx is cancelled. The
// outcome of each compaction that ran or failed is passed to report (which may
// be nil). A store whose log has permanently failed is skipped.
func (s *Store) RunCompactor(ctx context.Context, every time.Duration, report func(CompactionResult, error)) {
	t := time.NewTicker(every)
	defer t.Stop()
	s.runCompactor(ctx, t.C, report)
}

func (s *Store) runCompactor(ctx context.Context, tick <-chan time.Time, report func(CompactionResult, error)) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick:
			if s.LogFailure() != nil {
				continue
			}
			res, ran, err := s.CompactIfNeeded()
			if (ran || err != nil) && report != nil {
				report(res, err)
			}
		}
	}
}
