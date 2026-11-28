package wal

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash/crc32"
	"io"
	"strings"
	"testing"
	"testing/iotest"
)

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

func hexb(t testing.TB, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func mustAppend(t testing.TB, dst []byte, r Record) []byte {
	t.Helper()
	out, err := Append(dst, r)
	if err != nil {
		t.Fatalf("Append(%+v): %v", r, err)
	}
	return out
}

func sameRecord(a, b Record) bool {
	return a.Op == b.Op && a.Key == b.Key && a.ExpiresAt == b.ExpiresAt && bytes.Equal(a.Value, b.Value)
}

// frameWith wraps an arbitrary payload in a frame with a VALID checksum, so a
// test can present structurally malformed payloads that pass the CRC check.
func frameWith(payload []byte) []byte {
	b := make([]byte, frameHeaderSize, frameHeaderSize+len(payload))
	binary.LittleEndian.PutUint32(b[0:4], uint32(len(payload)))
	sum := crc32.Update(0, crcTable, b[0:4])
	sum = crc32.Update(sum, crcTable, payload)
	binary.LittleEndian.PutUint32(b[4:8], sum)
	return append(b, payload...)
}

// rawSet builds a set payload without any validation, so lengths can disagree
// with the data.
func rawSet(keyLen uint32, key []byte, exp int64, valLen uint32, value []byte) []byte {
	p := []byte{byte(OpSet)}
	p = binary.LittleEndian.AppendUint32(p, keyLen)
	p = append(p, key...)
	p = binary.LittleEndian.AppendUint64(p, uint64(exp))
	p = binary.LittleEndian.AppendUint32(p, valLen)
	return append(p, value...)
}

func rawDelete(keyLen uint32, key []byte) []byte {
	p := []byte{byte(OpDelete)}
	p = binary.LittleEndian.AppendUint32(p, keyLen)
	return append(p, key...)
}

// ---------------------------------------------------------------------------
// byte-exact format: golden vectors produced by an independent Python encoder
// (own CRC-32C implementation, validated against the standard check value).
// ---------------------------------------------------------------------------

var golden = []struct {
	name string
	rec  Record
	hex  string
}{
	{"set with ttl", Record{OpSet, "greeting", 1_700_000_000_000_000_000, []byte("hello")},
		"1e000000f7cfcf6a01080000006772656574696e6700002a36fe9c97170500000068656c6c6f"},
	{"set never expires", Record{OpSet, "k", 0, []byte("v")},
		"1300000068a142fa01010000006b00000000000000000100000076"},
	{"set empty key and value", Record{OpSet, "", 0, nil},
		"11000000f31f134c0100000000000000000000000000000000"},
	{"delete", Record{OpDelete, "greeting", 0, nil},
		"0d000000f81f81b402080000006772656574696e67"},
}

func TestGoldenRecordBytes(t *testing.T) {
	for _, g := range golden {
		t.Run(g.name, func(t *testing.T) {
			want := hexb(t, g.hex)
			if got := mustAppend(t, nil, g.rec); !bytes.Equal(got, want) {
				t.Fatalf("encoding differs from the independent encoder\n got  %x\n want %x", got, want)
			}
			rec, n, err := Decode(bytes.NewReader(want))
			if err != nil || n != len(want) || !sameRecord(rec, g.rec) {
				t.Fatalf("decode of golden bytes = %+v, %d, %v", rec, n, err)
			}
		})
	}
}

func TestGoldenHeaderBytes(t *testing.T) {
	want := hexb(t, "54544c4b5657414c0100") // "TTLKVWAL" + version 1
	if got := AppendHeader(nil); !bytes.Equal(got, want) {
		t.Fatalf("header = %x, want %x", got, want)
	}
	if HeaderSize != len(want) {
		t.Fatalf("HeaderSize = %d, want %d", HeaderSize, len(want))
	}
	if err := ReadHeader(bytes.NewReader(want)); err != nil {
		t.Fatalf("ReadHeader(golden) = %v", err)
	}
}

// ---------------------------------------------------------------------------
// header handling
// ---------------------------------------------------------------------------

func TestReadHeaderErrors(t *testing.T) {
	good := AppendHeader(nil)
	otherVersion := append([]byte(nil), good...)
	binary.LittleEndian.PutUint16(otherVersion[len(magic):], Version+1)

	cases := []struct {
		name string
		in   []byte
		want error
	}{
		{"empty input", nil, io.EOF},
		{"one byte", good[:1], ErrTruncated},
		{"magic only", good[:len(magic)], ErrTruncated},
		{"one byte short", good[:len(good)-1], ErrTruncated},
		{"wrong magic", append([]byte("NOTAWAL!"), 1, 0), ErrBadMagic},
		{"newer version", otherVersion, ErrUnsupportedVersion},
		{"version zero", append([]byte(magic), 0, 0), ErrUnsupportedVersion},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := ReadHeader(bytes.NewReader(tc.in)); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
}

func TestReadHeaderPassesIOErrorsThrough(t *testing.T) {
	boom := errors.New("disk on fire")
	r := io.MultiReader(bytes.NewReader(AppendHeader(nil)[:4]), iotest.ErrReader(boom))
	if err := ReadHeader(r); !errors.Is(err, boom) || errors.Is(err, ErrTruncated) {
		t.Fatalf("got %v, want the underlying I/O error", err)
	}
}

// ---------------------------------------------------------------------------
// round trips
// ---------------------------------------------------------------------------

func TestRoundTrip(t *testing.T) {
	cases := []struct {
		name string
		rec  Record
	}{
		{"set with ttl", Record{OpSet, "k", 1, []byte("v")}},
		{"set never expires", Record{OpSet, "k", 0, []byte("v")}},
		{"set empty value", Record{OpSet, "k", 5, []byte{}}},
		{"set empty key", Record{OpSet, "", 5, []byte("v")}},
		{"set max expiry", Record{OpSet, "k", 1<<63 - 1, []byte("v")}},
		{"set binary value", Record{OpSet, "k", 0, []byte{0, 1, 2, 0xff, 0xfe, 0}}},
		{"set unicode key", Record{OpSet, "ключ-鍵-🔑", 0, []byte("v")}},
		{"key with NUL and newline", Record{OpSet, "a\x00b\nc", 0, []byte("v")}},
		{"delete", Record{OpDelete, "k", 0, nil}},
		{"delete empty key", Record{OpDelete, "", 0, nil}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			enc := mustAppend(t, nil, tc.rec)
			got, n, err := Decode(bytes.NewReader(enc))
			if err != nil || n != len(enc) || !sameRecord(got, tc.rec) {
				t.Fatalf("round trip = %+v, %d, %v; want %+v, %d", got, n, err, tc.rec, len(enc))
			}
		})
	}
}

func TestMaxSizeRecordRoundTrip(t *testing.T) {
	rec := Record{OpSet, strings.Repeat("k", MaxKeyBytes), 42, bytes.Repeat([]byte{0xAB}, MaxValueBytes)}
	enc := mustAppend(t, nil, rec)
	if len(enc) != frameHeaderSize+MaxPayloadBytes {
		t.Fatalf("largest record is %d bytes, want exactly %d", len(enc), frameHeaderSize+MaxPayloadBytes)
	}
	got, n, err := Decode(bytes.NewReader(enc))
	if err != nil || n != len(enc) || !sameRecord(got, rec) {
		t.Fatalf("max-size round trip failed: n=%d err=%v", n, err)
	}
}

func TestStreamOfRecordsAndCleanEOF(t *testing.T) {
	recs := []Record{
		{OpSet, "a", 0, []byte("1")},
		{OpSet, "b", 99, []byte("22")},
		{OpDelete, "a", 0, nil},
		{OpSet, "c", 0, []byte{}},
	}
	stream := AppendHeader(nil)
	var ends []int
	for _, r := range recs {
		stream = mustAppend(t, stream, r)
		ends = append(ends, len(stream))
	}

	rd := bytes.NewReader(stream)
	if err := ReadHeader(rd); err != nil {
		t.Fatal(err)
	}
	offset := HeaderSize
	for i, want := range recs {
		got, n, err := Decode(rd)
		offset += n
		if err != nil || !sameRecord(got, want) || offset != ends[i] {
			t.Fatalf("record %d: %+v n=%d err=%v offset=%d want end %d", i, got, n, err, offset, ends[i])
		}
	}
	if _, n, err := Decode(rd); err != io.EOF || n != 0 {
		t.Fatalf("at end of stream: n=%d err=%v, want 0, io.EOF", n, err)
	}
}

func TestDecodeToleratesAwkwardReaders(t *testing.T) {
	enc := mustAppend(t, nil, Record{OpSet, "key", 7, []byte("value")})
	readers := map[string]io.Reader{
		"one byte at a time":     iotest.OneByteReader(bytes.NewReader(enc)),
		"data returned with EOF": iotest.DataErrReader(bytes.NewReader(enc)),
		"half reader":            iotest.HalfReader(bytes.NewReader(enc)),
	}
	for name, r := range readers {
		t.Run(name, func(t *testing.T) {
			got, n, err := Decode(r)
			if err != nil || n != len(enc) || got.Key != "key" || string(got.Value) != "value" {
				t.Fatalf("got %+v n=%d err=%v", got, n, err)
			}
		})
	}
}

func TestDecodedValueDoesNotAliasInput(t *testing.T) {
	enc := mustAppend(t, nil, Record{OpSet, "k", 0, []byte("hello")})
	src := append([]byte(nil), enc...)
	got, _, err := Decode(bytes.NewReader(src))
	if err != nil {
		t.Fatal(err)
	}
	for i := range src {
		src[i] = 0
	}
	if string(got.Value) != "hello" || got.Key != "k" {
		t.Fatalf("decoded record changed when the input buffer was overwritten: %+v", got)
	}
}

// ---------------------------------------------------------------------------
// Append behaviour
// ---------------------------------------------------------------------------

func TestAppendExtendsAndPreservesDst(t *testing.T) {
	prefix := []byte("prefix-bytes")
	dst := append(make([]byte, 0, 4), prefix...) // forces growth
	out := mustAppend(t, dst, Record{OpSet, "k", 0, []byte("v")})
	if !bytes.Equal(out[:len(prefix)], prefix) {
		t.Fatalf("existing bytes were modified: %q", out[:len(prefix)])
	}
	if _, _, err := Decode(bytes.NewReader(out[len(prefix):])); err != nil {
		t.Fatalf("appended record does not decode: %v", err)
	}
}

func TestAppendRejectsInvalidRecordsAndLeavesDstUnchanged(t *testing.T) {
	cases := []struct {
		name string
		rec  Record
	}{
		{"key too long", Record{OpSet, strings.Repeat("k", MaxKeyBytes+1), 0, nil}},
		{"delete key too long", Record{OpDelete, strings.Repeat("k", MaxKeyBytes+1), 0, nil}},
		{"value too large", Record{OpSet, "k", 0, make([]byte, MaxValueBytes+1)}},
		{"negative expiry", Record{OpSet, "k", -1, []byte("v")}},
		{"unknown op zero", Record{Op(0), "k", 0, nil}},
		{"unknown op three", Record{Op(3), "k", 0, nil}},
		{"delete with value", Record{OpDelete, "k", 0, []byte("v")}},
		{"delete with expiry", Record{OpDelete, "k", 5, nil}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dst := []byte("keep")
			out, err := Append(dst, tc.rec)
			if !errors.Is(err, ErrInvalidRecord) {
				t.Fatalf("err = %v, want ErrInvalidRecord", err)
			}
			if string(out) != "keep" {
				t.Fatalf("dst changed to %q on error", out)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// truncation and corruption
// ---------------------------------------------------------------------------

func sampleRecords() []Record {
	return []Record{
		{OpSet, "greeting", 1_700_000_000_000_000_000, []byte("hello")},
		{OpSet, "", 0, nil},
		{OpDelete, "greeting", 0, nil},
	}
}

// A crash during an append leaves a prefix of the record on disk. Every proper
// prefix must be reported as truncation, never as success and never as another
// kind of corruption, and the byte count must match what was read.
func TestTruncationAtEveryOffset(t *testing.T) {
	for _, rec := range sampleRecords() {
		enc := mustAppend(t, nil, rec)
		if _, n, err := Decode(bytes.NewReader(nil)); err != io.EOF || n != 0 {
			t.Fatalf("empty input: n=%d err=%v", n, err)
		}
		for k := 1; k < len(enc); k++ {
			_, n, err := Decode(bytes.NewReader(enc[:k]))
			if !errors.Is(err, ErrTruncated) || n != k {
				t.Fatalf("%v cut at %d/%d: n=%d err=%v, want ErrTruncated with n=%d", rec.Op, k, len(enc), n, err, k)
			}
		}
	}
}

// Flipping any single bit anywhere in a record must be detected.
func TestBitFlipAtEveryPositionIsDetected(t *testing.T) {
	records := append(sampleRecords(),
		Record{OpSet, strings.Repeat("key", 40), 123456789, bytes.Repeat([]byte("value-"), 40)})
	for _, rec := range records {
		enc := mustAppend(t, nil, rec)
		for i := 0; i < len(enc)*8; i++ {
			mutated := append([]byte(nil), enc...)
			mutated[i/8] ^= 1 << (i % 8)
			got, _, err := Decode(bytes.NewReader(mutated))
			if err == nil {
				t.Fatalf("%v: flipping bit %d went undetected (decoded %+v)", rec.Op, i, got)
			}
			if !errors.Is(err, ErrChecksum) && !errors.Is(err, ErrCorrupt) && !errors.Is(err, ErrTruncated) {
				t.Fatalf("%v: flipping bit %d gave unclassified error %v", rec.Op, i, err)
			}
		}
	}
}

func TestChecksumMismatchOnIntactFraming(t *testing.T) {
	enc := mustAppend(t, nil, Record{OpSet, "k", 0, []byte("v")})
	enc[len(enc)-1] ^= 0xFF // damage the value, framing stays valid
	if _, n, err := Decode(bytes.NewReader(enc)); !errors.Is(err, ErrChecksum) || n != len(enc) {
		t.Fatalf("n=%d err=%v, want ErrChecksum having read the whole record", n, err)
	}
}

// Payloads that pass the checksum but are structurally invalid must be
// rejected as ErrCorrupt (a bug or hostile writer, not a torn write).
func TestMalformedPayloadsWithValidChecksum(t *testing.T) {
	overKey := bytes.Repeat([]byte("k"), MaxKeyBytes+1)
	cases := []struct {
		name    string
		payload []byte
	}{
		{"empty payload", nil},
		{"op byte only", []byte{byte(OpSet)}},
		{"unknown op 0", append([]byte{0}, rawDelete(1, []byte("k"))[1:]...)},
		{"unknown op 3", append([]byte{3}, rawDelete(1, []byte("k"))[1:]...)},
		{"key length beyond payload", rawDelete(100, []byte("short"))},
		{"key length over maximum", rawDelete(uint32(len(overKey)), overKey)},
		{"set missing expiry and length", append([]byte{byte(OpSet), 1, 0, 0, 0}, 'k')},
		{"set missing value length", append(append([]byte{byte(OpSet), 1, 0, 0, 0, 'k'}, make([]byte, 8)...), 1, 2)},
		{"negative expiry", rawSet(1, []byte("k"), -5, 1, []byte("v"))},
		{"value length longer than data", rawSet(1, []byte("k"), 0, 10, []byte("v"))},
		{"value length shorter than data", rawSet(1, []byte("k"), 0, 0, []byte("trailing"))},
		{"value length over maximum", rawSet(1, []byte("k"), 0, MaxValueBytes+1, nil)},
		{"delete with trailing bytes", append(rawDelete(1, []byte("k")), 'x')},
		{"set with trailing byte", append(rawSet(1, []byte("k"), 0, 1, []byte("v")), 0)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			frame := frameWith(tc.payload)
			_, n, err := Decode(bytes.NewReader(frame))
			if !errors.Is(err, ErrCorrupt) {
				t.Fatalf("err = %v, want ErrCorrupt", err)
			}
			if n != len(frame) {
				t.Fatalf("n = %d, want the whole frame (%d)", n, len(frame))
			}
		})
	}
}

// A corrupted length field must be rejected on its own, before the decoder
// tries to read or allocate that many bytes.
func TestOversizedLengthIsRejectedImmediately(t *testing.T) {
	for _, length := range []uint32{MaxPayloadBytes + 1, 1 << 24, 0xFFFFFFFF} {
		hdr := make([]byte, frameHeaderSize)
		binary.LittleEndian.PutUint32(hdr[0:4], length)
		// Only the 8 header bytes exist. If the decoder tried to read the
		// payload it would report ErrTruncated instead of ErrCorrupt.
		_, n, err := Decode(bytes.NewReader(hdr))
		if !errors.Is(err, ErrCorrupt) || n != frameHeaderSize {
			t.Fatalf("length %d: n=%d err=%v, want ErrCorrupt after the 8 header bytes", length, n, err)
		}
	}
}

func TestLengthAtMaximumIsAcceptedThenTruncated(t *testing.T) {
	hdr := make([]byte, frameHeaderSize)
	binary.LittleEndian.PutUint32(hdr[0:4], MaxPayloadBytes)
	if _, _, err := Decode(bytes.NewReader(hdr)); !errors.Is(err, ErrTruncated) {
		t.Fatalf("err = %v, want ErrTruncated (length is legal, data is missing)", err)
	}
}

func TestDecodePassesIOErrorsThrough(t *testing.T) {
	boom := errors.New("read failed")
	enc := mustAppend(t, nil, Record{OpSet, "key", 0, []byte("value")})
	for _, k := range []int{0, 3, frameHeaderSize, frameHeaderSize + 4, len(enc) - 1} {
		r := io.MultiReader(bytes.NewReader(enc[:k]), iotest.ErrReader(boom))
		_, _, err := Decode(r)
		if !errors.Is(err, boom) || errors.Is(err, ErrTruncated) {
			t.Fatalf("failure after %d bytes: got %v, want the underlying I/O error", k, err)
		}
	}
}
