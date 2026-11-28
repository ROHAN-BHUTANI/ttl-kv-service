package wal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"
)

// partialFrame builds a frame header declaring `declared` payload bytes followed
// by only the given payload prefix, i.e. a record cut short by the end of file.
func partialFrame(declared uint32, prefix []byte) []byte {
	b := make([]byte, frameHeaderSize, frameHeaderSize+len(prefix))
	binary.LittleEndian.PutUint32(b[0:4], declared)
	binary.LittleEndian.PutUint32(b[4:8], 0xDEADBEEF) // not checked for a short frame
	return append(b, prefix...)
}

func le32(v uint32) []byte { return binary.LittleEndian.AppendUint32(nil, v) }

// A record that is cut short is a torn write only if what is visible is
// consistent with a well-formed record of the declared length. Each case below
// contradicts the declared length in a different way and must be corruption.
func TestReplayShortFinalFrameThatContradictsItselfIsCorruption(t *testing.T) {
	data, _, ends := buildLog(t, sampleRecs()[:2])
	end := int64(ends[1])
	negExpiry := bytes.Repeat([]byte{0xFF}, 8)

	cases := map[string][]byte{
		"declared length too short for any record": partialFrame(3, []byte{2, 0}),
		"unknown op":                              partialFrame(30, []byte{9, 0, 0, 0, 0, 'k'}),
		"key length beyond the maximum":           partialFrame(100, []byte{1, 0xFF, 0xFF, 0xFF, 0x00}),
		"delete whose length contradicts its key": partialFrame(100, []byte{2, 3, 0, 0, 0, 'a', 'b'}),
		"set too short for its key":               partialFrame(20, append([]byte{1, 10, 0, 0, 0}, 'a', 'b', 'c', 'd', 'e')),
		"set with a negative expiry":              partialFrame(100, append(append([]byte{1, 1, 0, 0, 0, 'k'}, negExpiry...), 0)),
		"value length beyond the maximum":         partialFrame(5+12+MaxValueBytes+1, append(append([]byte{1, 0, 0, 0, 0}, make([]byte, 8)...), le32(MaxValueBytes+1)...)),
		"set whose length contradicts its value":  partialFrame(100, append(append([]byte{1, 0, 0, 0, 0}, make([]byte, 8)...), le32(5)...)),
	}
	for name, tail := range cases {
		t.Run(name, func(t *testing.T) {
			res, got, err := replayBytes(append(append([]byte(nil), data...), tail...))
			ce := asCorruption(t, err)
			if ce.Offset != end || ce.Record != 2 || res.Torn != nil || len(got) != 2 {
				t.Fatalf("got %v offset=%d record=%d torn=%v", err, ce.Offset, ce.Record, res.Torn)
			}
		})
	}
}

// The matching controls: short frames whose visible part IS consistent are torn.
func TestReplayShortFinalFrameThatIsConsistentIsTorn(t *testing.T) {
	data, _, ends := buildLog(t, sampleRecs()[:2])
	end := int64(ends[1])
	cases := map[string][]byte{
		"frame header only":          partialFrame(22, nil),
		"op only":                    partialFrame(22, []byte{1}),
		"op and part of the key len": partialFrame(22, []byte{1, 0, 0}),
		"delete, key partly present": partialFrame(8, []byte{2, 3, 0, 0, 0, 'a'}),
		"set, value partly present":  partialFrame(22, append(append([]byte{1, 0, 0, 0, 0}, make([]byte, 8)...), append(le32(5), 'a', 'b')...)),
		"set, expiry partly present": partialFrame(22, append([]byte{1, 0, 0, 0, 0}, 1, 2, 3)),
	}
	for name, tail := range cases {
		t.Run(name, func(t *testing.T) {
			res, got, err := replayBytes(append(append([]byte(nil), data...), tail...))
			if err != nil || res.Torn == nil || res.Torn.Kind != TornTruncatedFrame || res.Torn.Offset != end ||
				res.Torn.Bytes != int64(len(tail)) || len(got) != 2 {
				t.Fatalf("got %+v torn=%+v err=%v", res, res.Torn, err)
			}
		})
	}
}

// A very large record cut in the middle has far more bytes after it than the
// consistency check needs; it must still be recognised as torn.
func TestReplayLargeFinalRecordCutInTheMiddleIsTorn(t *testing.T) {
	big := Record{Op: OpSet, Key: "big", Value: bytes.Repeat([]byte("v"), 200_000)}
	data, starts, ends := buildLog(t, []Record{sampleRecs()[0], big})
	cut := starts[1] + (ends[1]-starts[1])/2
	res, got, err := replayBytes(data[:cut])
	if err != nil || res.Torn == nil || res.Torn.Offset != int64(starts[1]) || res.Torn.Bytes != int64(cut-starts[1]) || len(got) != 1 {
		t.Fatalf("got %+v torn=%+v err=%v", res, res.Torn, err)
	}
	// ...but with the value length field changed it is corruption, not a torn write.
	mutated := append([]byte(nil), data[:cut]...)
	mutated[starts[1]] ^= 0x01 // declared length is now one byte off
	if _, _, err := replayBytes(mutated); err == nil || !errors.Is(err, ErrCorruptLog) {
		t.Fatalf("a changed length on a large cut record must be corruption, got %v", err)
	}
}

// ---------------------------------------------------------------------------
// I/O failures are reported as such, never as corruption or a torn tail
// ---------------------------------------------------------------------------

type faultRS struct {
	data         []byte
	pos          int64
	seeks        int
	failSeekOn   int // 1-based number of the Seek call that fails; 0 = never
	reads        int
	failReadOn   int   // 1-based number of the Read call that fails; 0 = never
	failReadFrom int64 // reads at or beyond this offset fail; -1 = never
}

func (f *faultRS) Read(p []byte) (int, error) {
	f.reads++
	if f.reads == f.failReadOn {
		return 0, errBoom
	}
	end := int64(len(f.data))
	if f.failReadFrom >= 0 {
		if f.pos >= f.failReadFrom {
			return 0, errBoom
		}
		if f.failReadFrom < end {
			end = f.failReadFrom
		}
	}
	if f.pos >= end {
		return 0, io.EOF
	}
	n := copy(p, f.data[f.pos:end])
	f.pos += int64(n)
	return n, nil
}

func (f *faultRS) Seek(off int64, whence int) (int64, error) {
	f.seeks++
	if f.seeks == f.failSeekOn {
		return 0, errBoom
	}
	switch whence {
	case io.SeekStart:
		f.pos = off
	case io.SeekEnd:
		f.pos = int64(len(f.data)) + off
	default:
		f.pos += off
	}
	return f.pos, nil
}

func sameResult(a, b ReplayResult) bool {
	if (a.Torn == nil) != (b.Torn == nil) || (a.Torn != nil && *a.Torn != *b.Torn) {
		return false
	}
	a.Torn, b.Torn = nil, nil
	return a == b
}

func TestReplayIOFailuresAreNeverMistakenForCorruption(t *testing.T) {
	base, _, ends := buildLog(t, sampleRecs()[:3])
	inputs := map[string][]byte{
		"partial header":       AppendHeader(nil)[:5],
		"torn truncated frame": append(append([]byte(nil), base...), partialFrame(22, []byte{1, 0, 0, 0, 0})...),
		"zero tail":            append(append([]byte(nil), base...), make([]byte, 40)...),
		"checksum failure":     append(append([]byte(nil), base[:ends[2]-1]...), base[ends[2]-1]^0xFF),
		"valid":                base,
	}
	for name, data := range inputs {
		t.Run(name, func(t *testing.T) {
			want, _, wantErr := replayBytes(data)
			check := func(what string, f *faultRS) {
				res, err := Replay(f, func(Record) error { return nil })
				switch {
				case err == nil:
					if wantErr != nil || !sameResult(res, want) {
						t.Fatalf("%s: succeeded but with a different outcome (%+v vs %+v, want error %v)", what, res, want, wantErr)
					}
				case errors.Is(err, errBoom):
					if errors.Is(err, ErrCorruptLog) {
						t.Fatalf("%s: an I/O failure was reported as corruption: %v", what, err)
					}
				case wantErr != nil && errors.Is(err, ErrCorruptLog):
					// the fault happened after the damage had already been diagnosed
				default:
					t.Fatalf("%s: unexpected error %v", what, err)
				}
			}
			for n := 1; n <= 8; n++ {
				check("seek failure", &faultRS{data: data, failSeekOn: n, failReadFrom: -1})
			}
			for n := 1; n <= 12; n++ {
				check("nth read failure", &faultRS{data: data, failReadOn: n, failReadFrom: -1})
			}
			for at := int64(0); at <= int64(len(data)); at++ {
				check("read failure", &faultRS{data: data, failReadFrom: at})
			}
		})
	}
}
