package wal

import (
	"errors"
	"fmt"
	"io"
	"sync"
	"time"
)

// File is the subset of *os.File that Writer needs. Tests substitute a double.
type File interface {
	Write(p []byte) (int, error)
	Sync() error
	Close() error
}

// SyncPolicy chooses when a Writer asks the file to flush to stable storage.
type SyncPolicy int

const (
	// SyncAlways calls Sync after every Append and reports success only after
	// Sync has succeeded.
	SyncAlways SyncPolicy = iota + 1
	// SyncInterval calls Sync from a background goroutine every Options.Interval,
	// and only if something was written since the last Sync.
	SyncInterval
	// SyncNone never calls Sync, not even from Close.
	SyncNone
)

func (p SyncPolicy) String() string {
	switch p {
	case SyncAlways:
		return "always"
	case SyncInterval:
		return "interval"
	case SyncNone:
		return "none"
	}
	return fmt.Sprintf("SyncPolicy(%d)", int(p))
}

// Options configures a Writer.
type Options struct {
	Policy SyncPolicy
	// Interval is the period of the background Sync. Required (> 0) for
	// SyncInterval, ignored otherwise.
	Interval time.Duration
	// WriteHeader makes NewWriter write the file header first. Set it only
	// when the file is new and empty.
	WriteHeader bool
	// InitialSize is the current length of the file, which must be positioned at
	// its end; it seeds Size. Zero for a new empty file.
	InitialSize int64
}

// Validate reports whether the options are usable, so that a caller can reject
// a bad configuration before it touches any file. The error wraps
// ErrInvalidOptions.
func (o Options) Validate() error {
	if o.InitialSize < 0 {
		return fmt.Errorf("%w: negative InitialSize %d", ErrInvalidOptions, o.InitialSize)
	}
	switch o.Policy {
	case SyncAlways, SyncNone:
	case SyncInterval:
		if o.Interval <= 0 {
			return fmt.Errorf("%w: interval policy needs Interval > 0, got %v", ErrInvalidOptions, o.Interval)
		}
	default:
		return fmt.Errorf("%w: unknown policy %v", ErrInvalidOptions, o.Policy)
	}
	return nil
}

// Errors returned by Writer. Use errors.Is to test for them.
var (
	// ErrInvalidOptions means NewWriter was given an unusable configuration.
	ErrInvalidOptions = errors.New("wal: invalid writer options")
	// ErrClosed means the Writer has been closed.
	ErrClosed = errors.New("wal: writer is closed")
	// ErrFailed means a write or sync failed. The writer then refuses all
	// further appends, because the state of the file is no longer known. The
	// original error is wrapped and available through errors.Is/As.
	ErrFailed = errors.New("wal: writer failed")
)

// Writer appends records to a log file. It is safe for concurrent use.
//
// What a nil error from Append means depends on the policy:
//
//	SyncAlways   The record was written in full and Sync then succeeded. The
//	             record is as durable as the file system's fsync makes it.
//	SyncInterval The record was written in full to the file, which normally
//	             means it sits in operating-system buffers. It is NOT durable.
//	             It becomes durable only when a later background Sync succeeds,
//	             which the caller is not told about. If the process or machine
//	             crashes first, every record since the last completed Sync can
//	             be lost, even though each Append returned nil. Only a nil
//	             result from Close guarantees that all earlier appends are
//	             durable. A failed background Sync is reported by the next
//	             Append or by Close, and it leaves the durability of all
//	             records since the previous successful Sync unknown.
//	SyncNone     The record was written in full to the file. No Sync is ever
//	             requested, so durability is whatever the operating system
//	             decides.
//
// If Append returns an error, the record may nevertheless be present in the
// file, wholly or partly (a partial record is possible after a failed write,
// and a complete record is possible after a failed Sync). Callers must treat
// such an append as not acknowledged but must not assume it is absent.
//
// Any write error, short write or Sync error is fatal for the Writer: it
// records the failure, and every later Append returns an error wrapping
// ErrFailed without touching the file. A rejected invalid Record (see
// ErrInvalidRecord) writes nothing and does not fail the Writer.
type Writer struct {
	policy SyncPolicy

	mu     sync.Mutex // guards everything below; also serialises writes to f
	f      File
	buf    []byte // reused encoding buffer
	dirty  bool   // SyncInterval: data written since the last Sync started
	closed bool
	failed error // sticky; wraps ErrFailed
	size   int64 // bytes in the file: InitialSize plus everything written

	// SyncInterval background goroutine; nil channels for other policies.
	stop chan struct{}
	done chan struct{}

	closeOnce sync.Once
	closeErr  error
}

// NewWriter returns a Writer that appends to f, which must be positioned at the
// end of the log. On success the Writer owns f and Close closes it; on error
// the caller keeps ownership of f.
func NewWriter(f File, opts Options) (*Writer, error) {
	return newWriter(f, opts, func(d time.Duration) (<-chan time.Time, func()) {
		t := time.NewTicker(d)
		return t.C, t.Stop
	}, nil)
}

// newWriter is NewWriter with an injectable tick source so tests need no real
// timers. newTicker returns the tick channel and a function that stops it. If
// tickHandled is not nil it is called after each tick has been fully handled, so
// a test can tell that a tick it delivered is finished and not still running.
func newWriter(f File, opts Options, newTicker func(time.Duration) (<-chan time.Time, func()), tickHandled func()) (*Writer, error) {
	if f == nil {
		return nil, fmt.Errorf("%w: nil file", ErrInvalidOptions)
	}
	if err := opts.Validate(); err != nil {
		return nil, err
	}

	w := &Writer{policy: opts.Policy, f: f, size: opts.InitialSize}
	if opts.WriteHeader {
		w.mu.Lock()
		err := w.appendLocked(AppendHeader(nil))
		w.mu.Unlock()
		if err != nil {
			return nil, err
		}
	}
	if opts.Policy == SyncInterval {
		tick, stopTicker := newTicker(opts.Interval)
		w.stop = make(chan struct{})
		w.done = make(chan struct{})
		go w.syncLoop(tick, stopTicker, tickHandled)
	}
	return w, nil
}

// Append encodes rec and writes it to the log. See the Writer documentation
// for what a nil result guarantees under each policy.
func (w *Writer) Append(rec Record) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	if w.failed != nil {
		return w.failed
	}
	buf, err := Append(w.buf[:0], rec)
	if err != nil {
		return err // nothing was written; the Writer stays usable
	}
	w.buf = buf
	return w.appendLocked(buf)
}

// appendLocked writes p and then applies the sync policy. w.mu must be held.
func (w *Writer) appendLocked(p []byte) error {
	n, err := w.f.Write(p)
	w.size += int64(n)
	if err == nil && n < len(p) {
		err = io.ErrShortWrite
	}
	if err != nil {
		return w.failLocked(fmt.Errorf("write: %w", err))
	}
	switch w.policy {
	case SyncAlways:
		if err := w.f.Sync(); err != nil {
			return w.failLocked(fmt.Errorf("sync: %w", err))
		}
	case SyncInterval:
		w.dirty = true
	}
	return nil
}

// failLocked records the first failure and returns it. w.mu must be held.
func (w *Writer) failLocked(cause error) error {
	if w.failed == nil {
		w.failed = fmt.Errorf("%w: %w", ErrFailed, cause)
	}
	return w.failed
}

// syncLoop is the SyncInterval background goroutine. It exits when stop is
// closed; Close waits for it through done.
func (w *Writer) syncLoop(tick <-chan time.Time, stopTicker func(), tickHandled func()) {
	defer close(w.done)
	defer stopTicker()
	for {
		select {
		case <-tick:
			w.backgroundSync()
			if tickHandled != nil {
				tickHandled()
			}
		case <-w.stop:
			return
		}
	}
}

// backgroundSync syncs everything written so far. The lock is released while
// Sync runs so that Append is not stalled by a slow fsync; anything written
// meanwhile marks the writer dirty again and is covered by the next tick.
func (w *Writer) backgroundSync() {
	w.mu.Lock()
	if w.failed != nil || !w.dirty {
		w.mu.Unlock()
		return
	}
	w.dirty = false
	f := w.f
	w.mu.Unlock()

	if err := f.Sync(); err != nil {
		w.mu.Lock()
		w.failLocked(fmt.Errorf("sync: %w", err))
		w.mu.Unlock()
	}
}

// Size returns the length of the log file as this Writer knows it: the initial
// size plus every byte it has written, including a partial write that failed.
func (w *Writer) Size() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.size
}

// Err returns the error that permanently failed the Writer (it wraps ErrFailed),
// or nil if the Writer has not failed. It reports a failed background Sync as
// soon as it happens, without waiting for the next Append. It is unaffected by
// Close.
func (w *Writer) Err() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.failed
}

// Close stops the background goroutine (SyncInterval), performs a final Sync if
// the policy is SyncInterval and records are pending, and closes the file. It is
// safe to call repeatedly and from several goroutines: the work is done once and
// every call returns the same result. A nil result under SyncInterval means all
// earlier appends are durable. Under SyncNone no Sync is performed.
//
// If the Writer had failed, Close still closes the file and returns the failure
// (wrapping ErrFailed), joined with any error from closing the file.
func (w *Writer) Close() error {
	w.closeOnce.Do(func() { w.closeErr = w.doClose() })
	return w.closeErr
}

func (w *Writer) doClose() error {
	w.mu.Lock()
	w.closed = true // from here Append returns ErrClosed
	w.mu.Unlock()

	if w.done != nil {
		close(w.stop)
		<-w.done // an in-flight background Sync finishes first
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.policy == SyncInterval && w.failed == nil && w.dirty {
		if err := w.f.Sync(); err != nil {
			w.failLocked(fmt.Errorf("sync on close: %w", err))
		} else {
			w.dirty = false
		}
	}
	var closeErr error
	if err := w.f.Close(); err != nil {
		closeErr = fmt.Errorf("close: %w", err)
	}
	return errors.Join(w.failed, closeErr)
}
