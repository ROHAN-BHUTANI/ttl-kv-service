// Package wal defines the on-disk record format for the TTL KV write-ahead log.
//
// record.go is a pure codec: it converts records to and from bytes and
// validates them, and opens no files. writer.go appends encoded records to a File
// with a chosen sync policy; replay.go reads a log back; dirlock*.go and
// rename*.go are the file-system helpers. internal/store uses all of them.
//
// File layout (all integers little-endian):
//
//	header : "TTLKVWAL" (8 bytes) | version (uint16)
//	record : length (uint32) | checksum (uint32) | payload (length bytes)
//
// The checksum is CRC-32C (Castagnoli) over the 4 length bytes followed by the
// payload, so a corrupted length is detected like any other corruption.
//
// Payload layout:
//
//	set    : op=1 | keyLen (uint32) | key | expiresAt (int64) | valueLen (uint32) | value
//	delete : op=2 | keyLen (uint32) | key
//
// expiresAt is an absolute Unix time in nanoseconds; 0 means "never expires".
// The encoding is canonical: a given Record has exactly one valid encoding,
// and the decoder rejects anything else (trailing bytes, unknown op, a delete
// carrying a value, and so on).
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
)

const (
	// Version is the file format version written by this package.
	Version uint16 = 1

	magic = "TTLKVWAL"

	// HeaderSize is the size in bytes of the file header.
	HeaderSize = len(magic) + 2

	frameHeaderSize = 8 // length (4) + checksum (4)

	// MaxKeyBytes and MaxValueBytes bound a single record. MaxValueBytes
	// matches the API's 1 MiB value limit.
	MaxKeyBytes   = 64 << 10
	MaxValueBytes = 1 << 20

	// MaxPayloadBytes is the largest payload a valid record can have. The
	// decoder checks the length field against it before allocating.
	MaxPayloadBytes = 1 + 4 + MaxKeyBytes + 8 + 4 + MaxValueBytes
)

// Op is the kind of mutation a record describes.
type Op uint8

const (
	OpSet    Op = 1
	OpDelete Op = 2
)

// Record is one logged mutation. For OpDelete, ExpiresAt must be 0 and Value
// must be empty.
type Record struct {
	Op        Op
	Key       string
	ExpiresAt int64 // Unix nanoseconds; 0 = never expires
	Value     []byte
}

// Errors returned by the codec. Use errors.Is to test for them.
var (
	// ErrTruncated means the input ended in the middle of a record or header.
	// At the end of a log this is the signature of a crash during an append.
	ErrTruncated = errors.New("wal: truncated record")
	// ErrChecksum means a complete record was read but its checksum is wrong.
	ErrChecksum = errors.New("wal: checksum mismatch")
	// ErrCorrupt means a record is structurally invalid even though its
	// checksum matched, or its length field is out of range.
	ErrCorrupt = errors.New("wal: corrupt record")
	// ErrInvalidRecord means a Record passed to Append cannot be encoded.
	ErrInvalidRecord = errors.New("wal: invalid record")
	// ErrBadMagic means the file does not start with the expected magic.
	ErrBadMagic = errors.New("wal: bad magic")
	// ErrUnsupportedVersion means the file was written by a different format version.
	ErrUnsupportedVersion = errors.New("wal: unsupported version")
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// AppendHeader appends the file header to dst and returns the extended slice.
func AppendHeader(dst []byte) []byte {
	dst = append(dst, magic...)
	return binary.LittleEndian.AppendUint16(dst, Version)
}

// ReadHeader reads and validates the file header. It returns io.EOF if the
// input is empty, ErrTruncated if it ends inside the header, ErrBadMagic or
// ErrUnsupportedVersion for a header that does not match, and any underlying
// read error unchanged.
func ReadHeader(r io.Reader) error {
	var h [HeaderSize]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return classifyReadErr(err)
	}
	if string(h[:len(magic)]) != magic {
		return ErrBadMagic
	}
	if v := binary.LittleEndian.Uint16(h[len(magic):]); v != Version {
		return fmt.Errorf("%w: file has version %d, this build supports %d", ErrUnsupportedVersion, v, Version)
	}
	return nil
}

// Append encodes rec, appends it to dst and returns the extended slice. If rec
// is invalid it returns dst unchanged and an error wrapping ErrInvalidRecord.
func Append(dst []byte, rec Record) ([]byte, error) {
	if err := validate(rec); err != nil {
		return dst, err
	}
	start := len(dst)
	dst = append(dst, make([]byte, frameHeaderSize)...) // filled in below
	dst = append(dst, byte(rec.Op))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(rec.Key)))
	dst = append(dst, rec.Key...)
	if rec.Op == OpSet {
		dst = binary.LittleEndian.AppendUint64(dst, uint64(rec.ExpiresAt))
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(rec.Value)))
		dst = append(dst, rec.Value...)
	}
	binary.LittleEndian.PutUint32(dst[start:], uint32(len(dst)-start-frameHeaderSize))
	sum := crc32.Update(0, crcTable, dst[start:start+4])
	sum = crc32.Update(sum, crcTable, dst[start+frameHeaderSize:])
	binary.LittleEndian.PutUint32(dst[start+4:], sum)
	return dst, nil
}

// Decode reads one record from r and returns it together with the number of
// bytes consumed from r (also on error, so a caller can locate the bad record).
//
// Errors: io.EOF if r is exhausted exactly at a record boundary; ErrTruncated
// if r ends inside a record; ErrChecksum if the record is complete but its
// checksum is wrong; ErrCorrupt if the length is out of range or the payload
// is malformed. A failure of r itself is returned unchanged.
func Decode(r io.Reader) (Record, int, error) {
	var h [frameHeaderSize]byte
	n, err := io.ReadFull(r, h[:])
	if err != nil {
		return Record{}, n, classifyReadErr(err)
	}
	length := binary.LittleEndian.Uint32(h[0:4])
	want := binary.LittleEndian.Uint32(h[4:8])
	if length > MaxPayloadBytes {
		return Record{}, n, fmt.Errorf("%w: payload length %d exceeds maximum %d", ErrCorrupt, length, MaxPayloadBytes)
	}
	payload := make([]byte, length)
	m, err := io.ReadFull(r, payload)
	n += m
	if err != nil {
		if err == io.EOF { // header was read, so a missing payload is truncation
			err = io.ErrUnexpectedEOF
		}
		return Record{}, n, classifyReadErr(err)
	}
	got := crc32.Update(0, crcTable, h[0:4])
	got = crc32.Update(got, crcTable, payload)
	if got != want {
		return Record{}, n, ErrChecksum
	}
	rec, err := parsePayload(payload)
	if err != nil {
		return Record{}, n, err
	}
	return rec, n, nil
}

// classifyReadErr maps the end-of-input errors of io.ReadFull onto this
// package's errors and passes real I/O failures through unchanged.
func classifyReadErr(err error) error {
	switch err {
	case io.EOF:
		return io.EOF
	case io.ErrUnexpectedEOF:
		return ErrTruncated
	}
	return err
}

func validate(rec Record) error {
	if len(rec.Key) > MaxKeyBytes {
		return fmt.Errorf("%w: key is %d bytes, maximum is %d", ErrInvalidRecord, len(rec.Key), MaxKeyBytes)
	}
	switch rec.Op {
	case OpSet:
		if len(rec.Value) > MaxValueBytes {
			return fmt.Errorf("%w: value is %d bytes, maximum is %d", ErrInvalidRecord, len(rec.Value), MaxValueBytes)
		}
		if rec.ExpiresAt < 0 {
			return fmt.Errorf("%w: negative expiresAt %d", ErrInvalidRecord, rec.ExpiresAt)
		}
	case OpDelete:
		if rec.ExpiresAt != 0 || len(rec.Value) != 0 {
			return fmt.Errorf("%w: delete must not carry a value or expiry", ErrInvalidRecord)
		}
	default:
		return fmt.Errorf("%w: unknown op %d", ErrInvalidRecord, rec.Op)
	}
	return nil
}

func parsePayload(p []byte) (Record, error) {
	corrupt := func(format string, args ...any) (Record, error) {
		return Record{}, fmt.Errorf("%w: "+format, append([]any{ErrCorrupt}, args...)...)
	}
	if len(p) < 1+4 {
		return corrupt("payload of %d bytes is too short", len(p))
	}
	op := Op(p[0])
	if op != OpSet && op != OpDelete {
		return corrupt("unknown op %d", p[0])
	}
	keyLen := binary.LittleEndian.Uint32(p[1:5])
	if keyLen > MaxKeyBytes {
		return corrupt("key length %d exceeds maximum %d", keyLen, MaxKeyBytes)
	}
	rest := p[5:]
	if uint32(len(rest)) < keyLen {
		return corrupt("key length %d exceeds remaining %d bytes", keyLen, len(rest))
	}
	rec := Record{Op: op, Key: string(rest[:keyLen])}
	rest = rest[keyLen:]
	if op == OpDelete {
		if len(rest) != 0 {
			return corrupt("delete record has %d trailing bytes", len(rest))
		}
		return rec, nil
	}
	if len(rest) < 8+4 {
		return corrupt("set record is missing expiry or value length")
	}
	exp := int64(binary.LittleEndian.Uint64(rest[:8]))
	if exp < 0 {
		return corrupt("negative expiresAt %d", exp)
	}
	valLen := binary.LittleEndian.Uint32(rest[8:12])
	rest = rest[12:]
	if valLen > MaxValueBytes {
		return corrupt("value length %d exceeds maximum %d", valLen, MaxValueBytes)
	}
	if uint32(len(rest)) != valLen {
		return corrupt("value length %d does not match remaining %d bytes", valLen, len(rest))
	}
	rec.ExpiresAt = exp
	rec.Value = append([]byte{}, rest...) // own copy, non-nil even when empty
	return rec, nil
}
