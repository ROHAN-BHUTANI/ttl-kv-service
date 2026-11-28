package store

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"time"

	"github.com/ROHAN-BHUTANI/ttl-kv-service/internal/wal"
)

// logFileName is the write-ahead log inside the data directory.
const logFileName = "wal.log"

// Options configures Open.
type Options struct {
	// Dir is the data directory. It is created if it does not exist. Required.
	Dir string
	// Policy is the sync policy of the log. The zero value means wal.SyncAlways.
	Policy wal.SyncPolicy
	// Interval is the background sync period for wal.SyncInterval.
	Interval time.Duration
	// CompactBytes is the log size at which CompactIfNeeded compacts (and only if
	// the log has also doubled since the last compaction). Zero disables
	// automatic compaction; Compact can still be called explicitly.
	CompactBytes int64
}

// Recovery reports what Open found and did.
type Recovery struct {
	// Records is the number of valid log records that were replayed.
	Records int
	// Keys is the number of live (unexpired) keys after replay.
	Keys int
	// Initialised is true when the log file was created, or re-created because it
	// held only a prefix of the header (a crash while it was first being created).
	Initialised bool
	// TruncatedTail is non-nil when an incomplete final write was found and
	// removed; it says what was removed.
	TruncatedTail *wal.TornTail
}

// file is what Open needs from the log file; tests inject failures through it.
type file interface {
	io.ReadWriteSeeker
	Truncate(size int64) error
	Sync() error
	Close() error
}

// deps are the replaceable pieces of Open.
type deps struct {
	now      func() time.Time
	syncDir  func(dir string) error
	openFile func(path string) (file, error)
	remove   func(path string) error
	rename   func(oldpath, newpath string) error
	// step, if set, is called after each named step of a compaction; tests use it
	// to capture the on-disk state at every point where a crash could happen.
	step func(name string)
}

// walOptions maps Options onto the log writer's options; the default policy is
// wal.SyncAlways.
func (o Options) walOptions() wal.Options {
	policy := o.Policy
	if policy == 0 {
		policy = wal.SyncAlways
	}
	return wal.Options{Policy: policy, Interval: o.Interval}
}

func realDeps() deps {
	return deps{
		now:     time.Now,
		syncDir: wal.SyncDir,
		remove:  os.Remove,
		rename:  wal.Rename,
		openFile: func(path string) (file, error) {
			return os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
		},
	}
}

// Open returns a Store backed by a write-ahead log in opts.Dir. It takes an
// exclusive lock on the directory, replays the existing log to rebuild memory,
// repairs an incomplete final write, and only then returns; the caller must not
// treat the service as ready before Open has returned. Call Close when done.
//
// Recovery rules (see wal.Replay):
//   - Records are applied in file order. A set whose absolute expiry time has
//     passed removes the key instead of setting it, so an expired key never
//     reappears, and an expired overwrite does not resurrect an older value.
//   - An empty log, or one holding only a prefix of the header, is initialised.
//   - An incomplete final write is removed: either a record cut short by the end
//     of the file (and consistent with an interrupted append), or an all-zero
//     tail no longer than one maximum-size record. The file is then synced.
//   - Anything else is a recovery failure and Open returns a *wal.CorruptionError
//     with the byte offset. Nothing is truncated, skipped or repaired, and the
//     file is left exactly as found.
//   - If the directory is already owned by another process, Open returns
//     wal.ErrLocked.
//
// A failed Open leaves the directory unlocked and every file closed; calling
// Open again is always safe, and recovering a recovered log changes nothing.
//
// Durability caveat (not exactly-once): if a write reaches the file but its sync
// fails, Set or Delete returns an error and memory is not updated, yet the
// record may survive and be replayed by the next Open. An operation that
// returned an error is therefore of uncertain outcome: it may or may not be
// present after a restart. Only an operation that returned nil under the
// SyncAlways policy is guaranteed to survive a crash.
func Open(opts Options) (*Store, error) {
	return open(opts, realDeps())
}

func open(opts Options, d deps) (*Store, error) {
	if opts.Dir == "" {
		return nil, errors.New("store: Options.Dir is empty")
	}
	wopts := opts.walOptions()
	if err := wopts.Validate(); err != nil { // reject bad configuration before touching any file
		return nil, fmt.Errorf("store: %w", err)
	}

	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, fmt.Errorf("store: creating data directory: %w", err)
	}
	lock, err := wal.LockDir(opts.Dir)
	if err != nil {
		return nil, fmt.Errorf("store: cannot own data directory %s: %w", opts.Dir, err)
	}
	path := filepath.Join(opts.Dir, logFileName)
	// A compaction file next to a log that is missing is not a crash this code can
	// produce (the log is replaced by rename, never deleted first). Refuse to start
	// rather than discard what may be the only copy and begin with an empty log.
	if _, err := os.Stat(path); errors.Is(err, fs.ErrNotExist) {
		if _, terr := os.Stat(path + tmpSuffix); terr == nil {
			lock.Unlock()
			return nil, fmt.Errorf("store: %w: %s is missing but %s exists; refusing to start (inspect both files)", ErrMissingLog, path, path+tmpSuffix)
		}
	}
	// A leftover compaction file is never part of the log: the rename that would
	// have made it so did not happen. Discard it.
	if err := d.remove(path + tmpSuffix); err != nil && !errors.Is(err, fs.ErrNotExist) {
		lock.Unlock()
		return nil, fmt.Errorf("store: removing a stale compaction file: %w", err)
	}
	f, err := d.openFile(path)
	if err != nil {
		lock.Unlock()
		return nil, fmt.Errorf("store: opening %s: %w", path, err)
	}

	s, rec, w, err := recoverLog(f, path, opts.Dir, wopts, d)
	if err != nil {
		f.Close()
		lock.Unlock()
		return nil, err
	}
	s.rec = rec
	s.p = &persist{
		dir: opts.Dir, path: path, wopts: wopts, d: d, lock: lock,
		compactBytes: opts.CompactBytes,
	}
	s.p.cur.Store(w)
	s.p.base.Store(estimateCompactedSize(s.data))
	s.log = s.p
	return s, nil
}

// recoverLog replays f into a new Store, repairs the file if needed and returns
// the store with a writer positioned at the end of the valid log.
func recoverLog(f file, path, dir string, wopts wal.Options, d deps) (*Store, Recovery, *wal.Writer, error) {
	s := New()
	s.now = d.now
	now := d.now()
	res, err := wal.Replay(f, func(r wal.Record) error {
		s.applyReplayed(r, now)
		return nil
	})
	if err != nil {
		return nil, Recovery{}, nil, fmt.Errorf("store: recovering %s: %w", path, err)
	}
	rec := Recovery{Records: res.Records, Keys: len(s.data)}

	end := res.ValidEnd
	switch {
	case res.NeedsHeader:
		// New file, or a crash while it was being created: start it afresh and make
		// the header and the directory entry durable before anything is acknowledged.
		hdr := wal.AppendHeader(nil)
		if err := f.Truncate(0); err != nil {
			return nil, rec, nil, fmt.Errorf("store: initialising %s: %w", path, err)
		}
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			return nil, rec, nil, fmt.Errorf("store: initialising %s: %w", path, err)
		}
		if n, err := f.Write(hdr); err != nil || n != len(hdr) {
			if err == nil {
				err = io.ErrShortWrite
			}
			return nil, rec, nil, fmt.Errorf("store: writing the header of %s: %w", path, err)
		}
		if err := f.Sync(); err != nil {
			return nil, rec, nil, fmt.Errorf("store: syncing %s: %w", path, err)
		}
		if err := d.syncDir(dir); err != nil {
			return nil, rec, nil, fmt.Errorf("store: syncing directory %s: %w", dir, err)
		}
		rec.Initialised = true
		end = int64(len(hdr))
	case res.Torn != nil:
		// Remove only the demonstrably incomplete final write, then make the
		// shorter file durable.
		if err := f.Truncate(res.ValidEnd); err != nil {
			return nil, rec, nil, fmt.Errorf("store: removing the incomplete tail of %s: %w", path, err)
		}
		if err := f.Sync(); err != nil {
			return nil, rec, nil, fmt.Errorf("store: syncing %s after removing the incomplete tail: %w", path, err)
		}
		rec.TruncatedTail = res.Torn
	}

	pos, err := f.Seek(0, io.SeekEnd)
	if err != nil {
		return nil, rec, nil, fmt.Errorf("store: positioning %s: %w", path, err)
	}
	if pos != end {
		return nil, rec, nil, fmt.Errorf("store: %s is %d bytes after recovery, expected %d", path, pos, end)
	}
	wopts.InitialSize = end
	w, err := wal.NewWriter(f, wopts)
	if err != nil {
		return nil, rec, nil, fmt.Errorf("store: %w", err)
	}
	return s, rec, w, nil
}

// applyReplayed applies one recovered record to memory. now is fixed for the
// whole replay.
func (s *Store) applyReplayed(r wal.Record, now time.Time) {
	switch r.Op {
	case wal.OpSet:
		e := entry{value: r.Value}
		if r.ExpiresAt != 0 {
			e.expiresAt = time.Unix(0, r.ExpiresAt)
		}
		if e.expired(now) {
			// The key expired while the service was down. Removing it (rather than
			// ignoring the record) matters: this record replaced any earlier value.
			delete(s.data, r.Key)
			return
		}
		s.data[r.Key] = e
	case wal.OpDelete:
		delete(s.data, r.Key)
	}
}

// LogFailure returns the error that permanently disabled writes to the log (a
// write or sync failure), or nil if the store has no log or the log is healthy.
// Once it is non-nil it stays non-nil: every later Set or Delete fails, while
// reads keep working from memory. A service should stop reporting itself ready.
func (s *Store) LogFailure() error {
	if r, ok := s.log.(interface{ Err() error }); ok {
		return r.Err()
	}
	return nil
}

// Recovery reports what Open found. It is the zero value for a store created
// with New or NewWithLog.
func (s *Store) Recovery() Recovery { return s.rec }

// Close finishes persistence: it waits for any in-flight mutation or
// compaction, stops the background sync, performs the final sync if the policy
// needs one, closes the log and releases the data directory. It is safe to call
// more than once; every call returns the same result. For a store without a log
// it does nothing.
func (s *Store) Close() error {
	s.closeOnce.Do(func() {
		if s.p == nil {
			return
		}
		s.wmu.Lock()
		defer s.wmu.Unlock()
		s.p.closed = true
		// Closing the writer performs the final sync (interval policy) and closes
		// the file; only then is the directory released to other processes.
		s.closeErr = errors.Join(s.p.cur.Load().Close(), s.p.lock.Unlock())
	})
	return s.closeErr
}
