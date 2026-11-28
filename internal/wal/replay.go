package wal

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// MaxRecordBytes is the size of the largest possible encoded record. A single
// interrupted append can leave at most this many bytes behind.
const MaxRecordBytes = frameHeaderSize + MaxPayloadBytes

// ErrCorruptLog is matched (errors.Is) by every *CorruptionError.
var ErrCorruptLog = errors.New("wal: corrupt log")

// CorruptionError reports damage that replay refuses to repair. Nothing is
// removed or skipped: the caller must decide what to do, typically by stopping.
type CorruptionError struct {
	// Offset is the byte offset of the first byte of the damaged record, or of
	// the damaged region (0 for the file header).
	Offset int64
	// Record is the number of valid records that precede the damage.
	Record int
	// Cause is the underlying codec error (ErrChecksum, ErrCorrupt, ErrBadMagic,
	// ErrUnsupportedVersion), if there is one.
	Cause  error
	Reason string
}

func (e *CorruptionError) Error() string {
	return fmt.Sprintf("wal: corrupt log at byte offset %d (after %d valid records): %s", e.Offset, e.Record, e.Reason)
}

// Unwrap lets errors.Is match ErrCorruptLog and the underlying cause.
func (e *CorruptionError) Unwrap() []error {
	if e.Cause == nil {
		return []error{ErrCorruptLog}
	}
	return []error{ErrCorruptLog, e.Cause}
}

// TornKind says why a final region was judged to be an incomplete write.
type TornKind int

const (
	// TornTruncatedFrame: the file ends inside the last record, and what is there
	// is consistent with an interrupted append of a well-formed record.
	TornTruncatedFrame TornKind = iota + 1
	// TornZeroTail: from Offset to the end of the file every byte is zero and
	// there are no more than MaxRecordBytes of them, which is what extending the
	// file by one interrupted append can leave behind.
	TornZeroTail
)

func (k TornKind) String() string {
	switch k {
	case TornTruncatedFrame:
		return "truncated final record"
	case TornZeroTail:
		return "zero-filled tail"
	}
	return fmt.Sprintf("TornKind(%d)", int(k))
}

// TornTail describes an incomplete final write. Replay never modifies the
// file; the caller may cut it back to Offset.
type TornTail struct {
	Offset int64 // where the incomplete region starts (equals ReplayResult.ValidEnd)
	Bytes  int64 // how many bytes it spans, up to the end of the file
	Kind   TornKind
}

// ReplayResult summarises a replay.
type ReplayResult struct {
	Size    int64 // size of the input
	Records int   // number of valid records delivered
	// ValidEnd is the offset just after the last valid record, or after the
	// header if there are none. It is 0 when NeedsHeader is set.
	ValidEnd int64
	// NeedsHeader is set when the input has no complete header: it is empty, or
	// shorter than the header and an exact prefix of it (a crash while the file
	// was being created). No record can exist, so the file must be initialised.
	NeedsHeader bool
	// Torn is non-nil when the log ends in an incomplete final write.
	Torn *TornTail
}

// Replay validates the log in rs and calls fn for every valid record, in file
// order. rs must be positioned anywhere; Replay seeks it to the start.
//
// Replay never writes and never skips damage:
//   - an empty file, or a prefix of the header, is reported through
//     ReplayResult.NeedsHeader;
//   - an incomplete final write is reported through ReplayResult.Torn, and only
//     in the two demonstrable cases described at TornKind;
//   - everything else (bad magic or version, a checksum failure on a complete
//     record, a malformed record, zeros followed by more data, damage in the
//     middle of the log, or a final record that is cut short in a way an
//     interrupted append cannot explain) is returned as a *CorruptionError.
//
// A complete final record whose checksum fails is deliberately not treated as
// a torn write: it may be media corruption of a record that was acknowledged.
//
// An error returned by fn stops the replay and is returned wrapped with the
// record's byte offset; it is not reported as corruption. A failure of rs
// itself is returned unchanged.
func Replay(rs io.ReadSeeker, fn func(Record) error) (ReplayResult, error) {
	size, err := rs.Seek(0, io.SeekEnd)
	if err != nil {
		return ReplayResult{}, err
	}
	if _, err := rs.Seek(0, io.SeekStart); err != nil {
		return ReplayResult{}, err
	}
	res := ReplayResult{Size: size}
	br := bufio.NewReaderSize(rs, 64<<10)

	if herr := ReadHeader(br); herr != nil {
		switch {
		case herr == io.EOF:
			res.NeedsHeader = true
			return res, nil
		case errors.Is(herr, ErrTruncated):
			buf := make([]byte, size) // shorter than the header, so small
			if _, err := rs.Seek(0, io.SeekStart); err != nil {
				return res, err
			}
			if _, err := io.ReadFull(rs, buf); err != nil {
				return res, err
			}
			if bytes.HasPrefix(AppendHeader(nil), buf) {
				res.NeedsHeader = true
				return res, nil
			}
			return res, &CorruptionError{Cause: ErrBadMagic,
				Reason: fmt.Sprintf("file is %d bytes, shorter than the %d-byte header, and is not a prefix of it", size, HeaderSize)}
		case errors.Is(herr, ErrBadMagic), errors.Is(herr, ErrUnsupportedVersion):
			return res, &CorruptionError{Cause: herr, Reason: "invalid file header: " + herr.Error()}
		default:
			return res, herr
		}
	}

	offset := int64(HeaderSize)
	res.ValidEnd = offset
	for {
		rec, n, err := Decode(br)
		if err == nil {
			if cbErr := fn(rec); cbErr != nil {
				return res, fmt.Errorf("wal: applying record %d at byte offset %d: %w", res.Records, offset, cbErr)
			}
			offset += int64(n)
			res.Records++
			res.ValidEnd = offset
			continue
		}
		if err == io.EOF {
			return res, nil
		}
		if !errors.Is(err, ErrTruncated) && !errors.Is(err, ErrChecksum) && !errors.Is(err, ErrCorrupt) {
			return res, err // a real I/O failure
		}
		return classifyTail(rs, res, offset, n, err)
	}
}

// classifyTail decides whether the first bad record, at offset x, is a
// demonstrably incomplete final write or corruption. n is how many bytes the
// decoder consumed trying to read it.
func classifyTail(rs io.ReadSeeker, res ReplayResult, x int64, n int, derr error) (ReplayResult, error) {
	remaining := res.Size - x
	corrupt := func(cause error, format string, args ...any) (ReplayResult, error) {
		return res, &CorruptionError{Offset: x, Record: res.Records, Cause: cause, Reason: fmt.Sprintf(format, args...)}
	}
	torn := func(kind TornKind) (ReplayResult, error) {
		res.Torn = &TornTail{Offset: x, Bytes: remaining, Kind: kind}
		return res, nil
	}

	// Case 1: nothing but zeros to the end of the file.
	zeros, err := onlyZeros(rs, x, remaining)
	if err != nil {
		return res, err
	}
	if zeros {
		if remaining <= MaxRecordBytes {
			return torn(TornZeroTail)
		}
		return corrupt(ErrCorrupt, "%d zero bytes follow the last valid record, more than one interrupted append can leave (at most %d)",
			remaining, MaxRecordBytes)
	}

	switch {
	case errors.Is(derr, ErrTruncated):
		if remaining < frameHeaderSize {
			return torn(TornTruncatedFrame) // too short to be even a whole record header
		}
		if why, err := inconsistentPrefix(rs, x, remaining); err != nil {
			return res, err
		} else if why != "" {
			return corrupt(ErrCorrupt, "the file ends inside a record, but the record is not consistent with an interrupted write: %s", why)
		}
		return torn(TornTruncatedFrame)
	case errors.Is(derr, ErrChecksum):
		return corrupt(ErrChecksum, "a complete %d-byte record fails its checksum (%d bytes follow it); it is not an interrupted write",
			n, remaining-int64(n))
	default:
		return corrupt(ErrCorrupt, "%v", derr)
	}
}

// onlyZeros reports whether the n bytes starting at offset off are all zero.
func onlyZeros(rs io.ReadSeeker, off, n int64) (bool, error) {
	if _, err := rs.Seek(off, io.SeekStart); err != nil {
		return false, err
	}
	buf := make([]byte, 32<<10)
	for n > 0 {
		chunk := buf
		if int64(len(chunk)) > n {
			chunk = chunk[:n]
		}
		if _, err := io.ReadFull(rs, chunk); err != nil {
			return false, err
		}
		for _, b := range chunk {
			if b != 0 {
				return false, nil
			}
		}
		n -= int64(len(chunk))
	}
	return true, nil
}

// prefixNeeded is how many payload bytes are enough to check every field that
// can contradict the declared length.
const prefixNeeded = 1 + 4 + MaxKeyBytes + 8 + 4

// inconsistentPrefix examines a record frame that is cut short by the end of
// the file (at least its 8-byte frame header is present) and returns a reason
// if what is visible cannot be the beginning of a well-formed record of the
// declared length, or "" if it can. This is what separates an interrupted
// append from a corrupted length field: the length is a single field, so a
// corrupted one contradicts the key and value lengths stored inside the
// payload, while a genuine partial write keeps them consistent.
func inconsistentPrefix(rs io.ReadSeeker, x, remaining int64) (string, error) {
	if _, err := rs.Seek(x, io.SeekStart); err != nil {
		return "", err
	}
	var h [frameHeaderSize]byte
	if _, err := io.ReadFull(rs, h[:]); err != nil {
		return "", err
	}
	declared := uint64(binary.LittleEndian.Uint32(h[0:4]))
	visible := remaining - frameHeaderSize
	if visible > prefixNeeded {
		visible = prefixNeeded
	}
	p := make([]byte, visible)
	if _, err := io.ReadFull(rs, p); err != nil {
		return "", err
	}

	if declared < 1+4 {
		return fmt.Sprintf("declared payload length %d is too short for any record", declared), nil
	}
	if len(p) >= 1 && Op(p[0]) != OpSet && Op(p[0]) != OpDelete {
		return fmt.Sprintf("unknown op %d", p[0]), nil
	}
	if len(p) < 1+4 {
		return "", nil // too little is visible to contradict the declared length
	}
	keyLen := uint64(binary.LittleEndian.Uint32(p[1:5]))
	if keyLen > MaxKeyBytes {
		return fmt.Sprintf("key length %d exceeds the maximum %d", keyLen, MaxKeyBytes), nil
	}
	if Op(p[0]) == OpDelete {
		if declared != 5+keyLen {
			return fmt.Sprintf("declared payload length %d does not match a delete with a %d-byte key (%d)", declared, keyLen, 5+keyLen), nil
		}
		return "", nil
	}
	if declared < 5+keyLen+8+4 {
		return fmt.Sprintf("declared payload length %d is too short for a set with a %d-byte key", declared, keyLen), nil
	}
	off := 5 + int(keyLen)
	if len(p) >= off+8 && int64(binary.LittleEndian.Uint64(p[off:off+8])) < 0 {
		return "negative expiry", nil
	}
	if len(p) >= off+12 {
		valLen := uint64(binary.LittleEndian.Uint32(p[off+8 : off+12]))
		if valLen > MaxValueBytes {
			return fmt.Sprintf("value length %d exceeds the maximum %d", valLen, MaxValueBytes), nil
		}
		if declared != 5+keyLen+12+valLen {
			return fmt.Sprintf("declared payload length %d does not match key length %d and value length %d (%d)",
				declared, keyLen, valLen, 5+keyLen+12+valLen), nil
		}
	}
	return "", nil
}
