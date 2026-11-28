package wal

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
)

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

func sampleRecs() []Record {
	return []Record{
		{Op: OpSet, Key: "alpha", ExpiresAt: 0, Value: []byte("one")},
		{Op: OpSet, Key: "beta", ExpiresAt: 1_700_000_000_000_000_000, Value: []byte("two")},
		{Op: OpDelete, Key: "alpha"},
		{Op: OpSet, Key: "gamma", ExpiresAt: 0, Value: bytes.Repeat([]byte("g"), 200)},
		{Op: OpSet, Key: "", ExpiresAt: 0, Value: nil},
		{Op: OpDelete, Key: ""},
	}
}

// buildLog returns the file bytes for recs and, for each record, its start and
// end offset.
func buildLog(t testing.TB, recs []Record) (data []byte, starts, ends []int) {
	t.Helper()
	data = AppendHeader(nil)
	for _, r := range recs {
		starts = append(starts, len(data))
		data = mustAppend(t, data, r)
		ends = append(ends, len(data))
	}
	return data, starts, ends
}

func replayBytes(data []byte) (ReplayResult, []Record, error) {
	var got []Record
	res, err := Replay(bytes.NewReader(data), func(r Record) error {
		got = append(got, r)
		return nil
	})
	return res, got, err
}

func sameRecords(a, b []Record) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !sameRecord(a[i], b[i]) {
			return false
		}
	}
	return true
}

func asCorruption(t *testing.T, err error) *CorruptionError {
	t.Helper()
	var ce *CorruptionError
	if !errors.As(err, &ce) {
		t.Fatalf("error = %v (%T), want a *CorruptionError", err, err)
	}
	if !errors.Is(err, ErrCorruptLog) {
		t.Fatalf("%v does not match ErrCorruptLog", err)
	}
	return ce
}

// ---------------------------------------------------------------------------
// empty, partial and invalid headers
// ---------------------------------------------------------------------------

func TestReplayEmptyFile(t *testing.T) {
	called := false
	res, err := Replay(bytes.NewReader(nil), func(Record) error { called = true; return nil })
	if err != nil || !res.NeedsHeader || res.Size != 0 || res.Records != 0 || res.Torn != nil || called {
		t.Fatalf("got %+v, %v (called=%v)", res, err, called)
	}
}

func TestReplayPartialHeaderThatIsAPrefix(t *testing.T) {
	hdr := AppendHeader(nil)
	for n := 1; n < len(hdr); n++ {
		res, recs, err := replayBytes(hdr[:n])
		if err != nil || !res.NeedsHeader || res.Size != int64(n) || res.Records != 0 || len(recs) != 0 || res.Torn != nil {
			t.Fatalf("%d header bytes: %+v, %v", n, res, err)
		}
	}
}

func TestReplayPartialHeaderThatIsNotAPrefix(t *testing.T) {
	hdr := AppendHeader(nil)
	cases := map[string][]byte{
		"wrong first byte":   append([]byte("X"), hdr[1:5]...),
		"wrong magic":        []byte("NOTAWAL!"),
		"wrong version byte": append(append([]byte(nil), hdr[:9]...)[:8], 2),
		"zeros":              make([]byte, 5),
	}
	for name, data := range cases {
		t.Run(name, func(t *testing.T) {
			_, _, err := replayBytes(data)
			ce := asCorruption(t, err)
			if ce.Offset != 0 || !errors.Is(err, ErrBadMagic) {
				t.Fatalf("got offset %d / %v, want offset 0 and ErrBadMagic", ce.Offset, err)
			}
		})
	}
}

func TestReplayInvalidCompleteHeader(t *testing.T) {
	good := AppendHeader(nil)

	badMagic := append([]byte(nil), good...)
	badMagic[0] = 'X'
	_, _, err := replayBytes(badMagic)
	if ce := asCorruption(t, err); ce.Offset != 0 || !errors.Is(err, ErrBadMagic) {
		t.Fatalf("bad magic: %v", err)
	}

	newer := append([]byte(nil), good...)
	newer[len(magic)] = 2
	_, _, err = replayBytes(newer)
	if ce := asCorruption(t, err); ce.Offset != 0 || !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("unsupported version: %v", err)
	}
}

func TestReplayHeaderOnly(t *testing.T) {
	res, recs, err := replayBytes(AppendHeader(nil))
	if err != nil || res.NeedsHeader || res.Torn != nil || res.Records != 0 || len(recs) != 0 || res.ValidEnd != int64(HeaderSize) {
		t.Fatalf("got %+v, %v", res, err)
	}
}

// ---------------------------------------------------------------------------
// valid logs
// ---------------------------------------------------------------------------

func TestReplayValidLogDeliversRecordsInOrder(t *testing.T) {
	recs := sampleRecs()
	data, _, ends := buildLog(t, recs)
	res, got, err := replayBytes(data)
	if err != nil || res.Torn != nil || res.NeedsHeader {
		t.Fatalf("got %+v, %v", res, err)
	}
	if !sameRecords(got, recs) {
		t.Fatalf("records differ:\n got  %+v\n want %+v", got, recs)
	}
	if res.Records != len(recs) || res.ValidEnd != int64(len(data)) || res.ValidEnd != int64(ends[len(ends)-1]) || res.Size != int64(len(data)) {
		t.Fatalf("summary wrong: %+v (file is %d bytes)", res, len(data))
	}
}

func TestReplayIsRepeatable(t *testing.T) {
	data, _, _ := buildLog(t, sampleRecs())
	res1, got1, err1 := replayBytes(data)
	res2, got2, err2 := replayBytes(data)
	if err1 != nil || err2 != nil || res1 != res2 || !sameRecords(got1, got2) {
		t.Fatal("two replays of the same bytes gave different results")
	}
}

// ---------------------------------------------------------------------------
// torn final record: every truncation offset
// ---------------------------------------------------------------------------

func TestReplayTruncationAtEveryOffsetOfTheFinalRecord(t *testing.T) {
	all := sampleRecs()
	for last := range all {
		recs := all[:last+1]
		data, starts, ends := buildLog(t, recs)
		start, end := starts[last], ends[last]
		for cut := start; cut < end; cut++ {
			res, got, err := replayBytes(data[:cut])
			if err != nil {
				t.Fatalf("record %d cut at %d (%d bytes in): %v", last, cut, cut-start, err)
			}
			if cut == start { // the file ends exactly at the previous record's end
				if res.Torn != nil || res.Records != last || res.ValidEnd != int64(start) {
					t.Fatalf("record %d cut at its start: %+v", last, res)
				}
				continue
			}
			if res.Torn == nil || res.Torn.Offset != int64(start) || res.Torn.Bytes != int64(cut-start) ||
				res.Torn.Kind != TornTruncatedFrame || res.ValidEnd != int64(start) || res.Records != last {
				t.Fatalf("record %d cut %d bytes in: got %+v torn=%+v", last, cut-start, res, res.Torn)
			}
			if !sameRecords(got, recs[:last]) {
				t.Fatalf("record %d cut %d bytes in: delivered %d records, want %d", last, cut-start, len(got), last)
			}
		}
	}
}

func TestReplayEndingExactlyOnARecordBoundaryIsNotTorn(t *testing.T) {
	data, _, ends := buildLog(t, sampleRecs())
	for i, end := range ends {
		res, got, err := replayBytes(data[:end])
		if err != nil || res.Torn != nil || res.Records != i+1 || len(got) != i+1 || res.ValidEnd != int64(end) {
			t.Fatalf("log ending after record %d: %+v, %v", i, res, err)
		}
	}
}

// Truncating at ValidEnd and replaying again must change nothing: recovery is
// safe to repeat.
func TestReplayAfterTruncatingTheTornTailIsClean(t *testing.T) {
	data, starts, ends := buildLog(t, sampleRecs())
	damaged := map[string][]byte{
		"cut inside last record": data[:ends[len(ends)-1]-3],
		"cut inside header only": data[:starts[2]+5],
		"zero tail":              append(append([]byte(nil), data...), make([]byte, 40)...),
	}
	for name, in := range damaged {
		t.Run(name, func(t *testing.T) {
			res, recs, err := replayBytes(in)
			if err != nil || res.Torn == nil {
				t.Fatalf("setup: %+v, %v", res, err)
			}
			res2, recs2, err := replayBytes(in[:res.ValidEnd])
			if err != nil || res2.Torn != nil || res2.ValidEnd != res.ValidEnd || res2.Records != res.Records || !sameRecords(recs, recs2) {
				t.Fatalf("after truncating at ValidEnd: %+v, %v", res2, err)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// corruption is never repaired
// ---------------------------------------------------------------------------

func TestReplayBitFlipInAMiddleRecordIsCorruption(t *testing.T) {
	data, starts, ends := buildLog(t, sampleRecs())
	const victim = 2
	for bit := 0; bit < (ends[victim]-starts[victim])*8; bit++ {
		mutated := append([]byte(nil), data...)
		mutated[starts[victim]+bit/8] ^= 1 << (bit % 8)
		res, got, err := replayBytes(mutated)
		ce := asCorruption(t, err)
		if ce.Offset != int64(starts[victim]) || ce.Record != victim || res.Torn != nil || len(got) != victim {
			t.Fatalf("bit %d: offset=%d record=%d torn=%v delivered=%d; want offset %d after %d records, nothing torn",
				bit, ce.Offset, ce.Record, res.Torn, len(got), starts[victim], victim)
		}
	}
}

// A damaged FINAL record must never be mistaken for an interrupted write, even
// when the damage is in its length field (which can make the file look short).
func TestReplayBitFlipInTheFinalRecordIsCorruptionNotATornTail(t *testing.T) {
	all := sampleRecs()
	for last := range all {
		data, starts, ends := buildLog(t, all[:last+1])
		for bit := 0; bit < (ends[last]-starts[last])*8; bit++ {
			mutated := append([]byte(nil), data...)
			mutated[starts[last]+bit/8] ^= 1 << (bit % 8)
			res, got, err := replayBytes(mutated)
			if err == nil {
				t.Fatalf("record %d bit %d: no error (torn=%+v): damage was silently accepted", last, bit, res.Torn)
			}
			ce := asCorruption(t, err)
			if ce.Offset != int64(starts[last]) || ce.Record != last || res.Torn != nil || len(got) != last {
				t.Fatalf("record %d bit %d: offset=%d record=%d torn=%v delivered=%d", last, bit, ce.Offset, ce.Record, res.Torn, len(got))
			}
		}
	}
}

func TestReplayCompleteFinalRecordWithBadChecksumIsNotTruncated(t *testing.T) {
	data, starts, _ := buildLog(t, sampleRecs())
	data[len(data)-1] ^= 0xFF // damage the last byte of the last record
	res, got, err := replayBytes(data)
	ce := asCorruption(t, err)
	if !errors.Is(err, ErrChecksum) || ce.Offset != int64(starts[len(starts)-1]) || ce.Record != len(starts)-1 {
		t.Fatalf("got %v (offset %d, record %d)", err, ce.Offset, ce.Record)
	}
	if res.Torn != nil || len(got) != len(starts)-1 {
		t.Fatalf("a complete record with a bad checksum must not be reported as torn: %+v", res)
	}
	if !strings.Contains(err.Error(), fmt.Sprint(starts[len(starts)-1])) {
		t.Fatalf("message %q should contain the byte offset", err)
	}
}

func TestReplayMalformedPayloadWithValidChecksumIsCorruption(t *testing.T) {
	head, _, ends := buildLog(t, sampleRecs()[:2])
	bad := frameWith(rawSet(1, []byte("k"), -5, 1, []byte("v"))) // negative expiry, valid CRC
	data := append(append([]byte(nil), head...), bad...)
	data = mustAppend(t, data, Record{Op: OpSet, Key: "after", Value: []byte("x")})
	res, got, err := replayBytes(data)
	ce := asCorruption(t, err)
	if !errors.Is(err, ErrCorrupt) || ce.Offset != int64(ends[1]) || ce.Record != 2 || res.Torn != nil || len(got) != 2 {
		t.Fatalf("got %v offset=%d record=%d torn=%v delivered=%d", err, ce.Offset, ce.Record, res.Torn, len(got))
	}
}

// A length field that was corrupted upwards makes the decoder swallow the
// records after it. That must be reported as corruption, not as a short tail.
func TestReplayInflatedLengthInTheMiddleIsCorruption(t *testing.T) {
	data, starts, _ := buildLog(t, sampleRecs())
	mutated := append([]byte(nil), data...)
	mutated[starts[1]+1] = 0xFF // length becomes 0x0000FFxx, far beyond the real record
	res, got, err := replayBytes(mutated)
	ce := asCorruption(t, err)
	if ce.Offset != int64(starts[1]) || res.Torn != nil || len(got) != 1 {
		t.Fatalf("got %v offset=%d torn=%v delivered=%d", err, ce.Offset, res.Torn, len(got))
	}
}

// ---------------------------------------------------------------------------
// zero-filled tails
// ---------------------------------------------------------------------------

func TestReplayAllZeroTailIsATornWrite(t *testing.T) {
	data, _, ends := buildLog(t, sampleRecs()[:3])
	end := ends[2]
	for _, z := range []int{1, 2, 3, 7, 8, 9, 12, 13, 25, 64, 1000, MaxRecordBytes} {
		in := append(append([]byte(nil), data...), make([]byte, z)...)
		res, got, err := replayBytes(in)
		if err != nil || res.Torn == nil || res.Torn.Kind != TornZeroTail || res.Torn.Offset != int64(end) ||
			res.Torn.Bytes != int64(z) || res.ValidEnd != int64(end) || res.Records != 3 || len(got) != 3 {
			t.Fatalf("%d zero bytes: %+v torn=%+v err=%v", z, res, res.Torn, err)
		}
	}
}

func TestReplayZeroTailAfterTheHeaderOnly(t *testing.T) {
	in := append(AppendHeader(nil), make([]byte, 30)...)
	res, _, err := replayBytes(in)
	if err != nil || res.Torn == nil || res.Torn.Kind != TornZeroTail || res.Torn.Offset != int64(HeaderSize) || res.Records != 0 {
		t.Fatalf("got %+v torn=%+v err=%v", res, res.Torn, err)
	}
}

// One interrupted append cannot extend the file by more than one maximum-size
// record, so a longer zero run is not explained by a torn write.
func TestReplayZeroRunLongerThanOneRecordIsCorruption(t *testing.T) {
	data, _, ends := buildLog(t, sampleRecs()[:2])
	in := append(append([]byte(nil), data...), make([]byte, MaxRecordBytes+1)...)
	res, _, err := replayBytes(in)
	ce := asCorruption(t, err)
	if ce.Offset != int64(ends[1]) || res.Torn != nil {
		t.Fatalf("got %v offset=%d torn=%v", err, ce.Offset, res.Torn)
	}
}

func TestReplayZerosFollowedByDataAreCorruption(t *testing.T) {
	recs := sampleRecs()
	data, _, ends := buildLog(t, recs[:3])
	end := ends[2]
	next := mustAppend(t, nil, recs[3])
	for _, z := range []int{1, 7, 8, 9, 64} {
		for name, trailer := range map[string][]byte{
			"a valid record": next,
			"one data byte":  {0x01},
		} {
			if len(trailer) == 1 && z < frameHeaderSize-1 {
				continue // fewer than 8 bytes in total: see TestReplayTinyTailIsTornNotCorruption
			}
			in := append(append(append([]byte(nil), data...), make([]byte, z)...), trailer...)
			res, got, err := replayBytes(in)
			ce := asCorruption(t, err)
			if ce.Offset != int64(end) || ce.Record != 3 || res.Torn != nil || len(got) != 3 {
				t.Fatalf("%d zeros then %s: %v offset=%d record=%d torn=%v", z, name, err, ce.Offset, ce.Record, res.Torn)
			}
		}
	}
}

// A tail shorter than a frame header cannot hold a record (the smallest is 13
// bytes), and bytes such as 00 01 are a legitimate beginning of a frame whose
// length is 256, so such a tail is an interrupted append whatever it contains.
func TestReplayTinyTailIsTornNotCorruption(t *testing.T) {
	data, _, ends := buildLog(t, sampleRecs()[:3])
	for _, tail := range [][]byte{{0x00, 0x01}, {0x01}, {0xFF, 0xFF, 0xFF}, {0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01}} {
		in := append(append([]byte(nil), data...), tail...)
		res, got, err := replayBytes(in)
		if err != nil || res.Torn == nil || res.Torn.Offset != int64(ends[2]) || res.Torn.Bytes != int64(len(tail)) || len(got) != 3 {
			t.Fatalf("tail % x: %+v torn=%+v err=%v", tail, res, res.Torn, err)
		}
	}
}

func TestReplayZeroedMiddleRecordIsCorruption(t *testing.T) {
	data, starts, ends := buildLog(t, sampleRecs())
	mutated := append([]byte(nil), data...)
	for i := starts[2]; i < ends[2]; i++ {
		mutated[i] = 0
	}
	res, got, err := replayBytes(mutated)
	ce := asCorruption(t, err)
	if ce.Offset != int64(starts[2]) || res.Torn != nil || len(got) != 2 {
		t.Fatalf("got %v offset=%d torn=%v delivered=%d", err, ce.Offset, res.Torn, len(got))
	}
}

// ---------------------------------------------------------------------------
// errors that are not corruption
// ---------------------------------------------------------------------------

func TestReplayCallbackErrorStopsReplayWithTheOffset(t *testing.T) {
	data, starts, _ := buildLog(t, sampleRecs())
	n := 0
	res, err := Replay(bytes.NewReader(data), func(Record) error {
		n++
		if n == 3 {
			return errBoom
		}
		return nil
	})
	if !errors.Is(err, errBoom) || errors.Is(err, ErrCorruptLog) {
		t.Fatalf("err = %v, want the callback's error and not corruption", err)
	}
	if !strings.Contains(err.Error(), fmt.Sprint(starts[2])) || res.Records != 2 {
		t.Fatalf("err = %v, records = %d; want the offset %d and 2 applied records", err, res.Records, starts[2])
	}
}

type flakyReader struct {
	data   []byte
	pos    int
	failAt int // reads fail once pos reaches this offset
}

func (f *flakyReader) Read(p []byte) (int, error) {
	if f.pos >= f.failAt {
		return 0, errBoom
	}
	n := copy(p, f.data[f.pos:min(len(f.data), f.failAt)])
	f.pos += n
	if n == 0 {
		return 0, io.EOF
	}
	return n, nil
}

func (f *flakyReader) Seek(off int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
		f.pos = int(off)
	case io.SeekEnd:
		f.pos = len(f.data) + int(off)
	}
	return int64(f.pos), nil
}

func TestReplayPassesIOErrorsThroughUnchanged(t *testing.T) {
	data, _, ends := buildLog(t, sampleRecs())
	for _, failAt := range []int{3, HeaderSize + 4, ends[1] + 3, len(data) - 2} {
		_, err := Replay(&flakyReader{data: data, failAt: failAt}, func(Record) error { return nil })
		if !errors.Is(err, errBoom) || errors.Is(err, ErrCorruptLog) {
			t.Fatalf("read failure at %d: err = %v, want the I/O error and not corruption", failAt, err)
		}
	}
}

type brokenSeeker struct{ bytes.Reader }

func (brokenSeeker) Seek(int64, int) (int64, error) { return 0, errBoom }

func TestReplayPassesSeekErrorsThrough(t *testing.T) {
	if _, err := Replay(&brokenSeeker{}, func(Record) error { return nil }); !errors.Is(err, errBoom) {
		t.Fatalf("err = %v", err)
	}
}

func TestCorruptionErrorUnwrapsToItsCause(t *testing.T) {
	err := error(&CorruptionError{Offset: 42, Record: 7, Cause: ErrChecksum, Reason: "x"})
	if !errors.Is(err, ErrCorruptLog) || !errors.Is(err, ErrChecksum) || errors.Is(err, ErrBadMagic) {
		t.Fatal("unexpected errors.Is results")
	}
	if !strings.Contains(err.Error(), "42") || !strings.Contains(err.Error(), "7") {
		t.Fatalf("message %q should contain the offset and record count", err)
	}
	if e2 := error(&CorruptionError{Reason: "no cause"}); !errors.Is(e2, ErrCorruptLog) {
		t.Fatal("a CorruptionError without a cause must still match ErrCorruptLog")
	}
}

func TestTornKindString(t *testing.T) {
	for k, want := range map[TornKind]string{
		TornTruncatedFrame: "truncated final record", TornZeroTail: "zero-filled tail", TornKind(9): "TornKind(9)",
	} {
		if k.String() != want {
			t.Errorf("%d = %q, want %q", int(k), k.String(), want)
		}
	}
}
