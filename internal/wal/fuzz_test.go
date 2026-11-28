package wal

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

func isKnownDecodeError(err error) bool {
	return errors.Is(err, ErrTruncated) || errors.Is(err, ErrChecksum) || errors.Is(err, ErrCorrupt)
}

// FuzzDecode feeds arbitrary bytes to the decoder. Properties:
//  1. it never panics and never reports more bytes than it was given;
//  2. it fails only with a documented error;
//  3. canonical encoding: whatever it accepts, re-encoding yields exactly the
//     bytes that were consumed, so there is one valid encoding per record.
func FuzzDecode(f *testing.F) {
	for _, g := range golden {
		enc := hexb(f, g.hex)
		f.Add(enc)
		f.Add(enc[:len(enc)/2])    // truncated
		f.Add(append(enc, enc...)) // two records
		flipped := append([]byte(nil), enc...)
		flipped[len(flipped)-1] ^= 1 // checksum failure
		f.Add(flipped)
	}
	f.Add([]byte{})
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0})            // huge length
	f.Add(frameWith(rawSet(1, []byte("k"), -1, 1, []byte("v")))) // valid CRC, bad payload
	f.Add(frameWith(append(rawDelete(1, []byte("k")), 'x')))     // trailing byte

	f.Fuzz(func(t *testing.T, data []byte) {
		r := bytes.NewReader(data)
		consumed := 0
		for {
			rec, n, err := Decode(r)
			if n < 0 || consumed+n > len(data) {
				t.Fatalf("decoder claims %d bytes read, input has %d (already consumed %d)", n, len(data), consumed)
			}
			if err != nil {
				if err != io.EOF && !isKnownDecodeError(err) {
					t.Fatalf("undocumented error: %v", err)
				}
				return
			}
			re, aerr := Append(nil, rec)
			if aerr != nil {
				t.Fatalf("decoded record %+v cannot be re-encoded: %v", rec, aerr)
			}
			if !bytes.Equal(re, data[consumed:consumed+n]) {
				t.Fatalf("not canonical: decoded %+v from\n %x\nbut re-encodes to\n %x", rec, data[consumed:consumed+n], re)
			}
			consumed += n
		}
	})
}

// FuzzRoundTrip: any record that Append accepts must decode back to itself, and
// any record it refuses must be refused with ErrInvalidRecord.
func FuzzRoundTrip(f *testing.F) {
	f.Add(uint8(OpSet), "key", int64(0), []byte("value"))
	f.Add(uint8(OpSet), "", int64(1<<62), []byte{})
	f.Add(uint8(OpDelete), "key", int64(0), []byte(nil))
	f.Add(uint8(OpDelete), "key", int64(5), []byte("x"))
	f.Add(uint8(0), "k", int64(-1), []byte("v"))
	f.Add(uint8(OpSet), "k\x00\xff", int64(-9), []byte{0, 1, 2})

	f.Fuzz(func(t *testing.T, op uint8, key string, exp int64, value []byte) {
		rec := Record{Op: Op(op), Key: key, ExpiresAt: exp, Value: value}
		enc, err := Append(nil, rec)
		if err != nil {
			if !errors.Is(err, ErrInvalidRecord) {
				t.Fatalf("unexpected error type: %v", err)
			}
			return
		}
		got, n, derr := Decode(bytes.NewReader(enc))
		if derr != nil || n != len(enc) || !sameRecord(got, rec) {
			t.Fatalf("round trip of %+v gave %+v, n=%d, err=%v", rec, got, n, derr)
		}
	})
}

// FuzzReadHeader: arbitrary bytes never panic, and success means the input
// really starts with a valid header.
func FuzzReadHeader(f *testing.F) {
	f.Add(AppendHeader(nil))
	f.Add([]byte("TTLKVWAL"))
	f.Add([]byte("TTLKVWAL\x02\x00"))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		if err := ReadHeader(bytes.NewReader(data)); err == nil {
			if len(data) < HeaderSize || !bytes.Equal(data[:HeaderSize], AppendHeader(nil)) {
				t.Fatalf("accepted an invalid header: %x", data)
			}
		}
	})
}

// FuzzReplay feeds arbitrary bytes to Replay. Properties:
//  1. it never panics, and fails only with a *CorruptionError;
//  2. if it succeeds, the accepted prefix is exactly the canonical encoding of
//     the records it delivered, and nothing but a declared torn tail follows it;
//  3. replaying that prefix again (what a restart after truncation does) gives
//     the same records, no torn tail, and the same end.
func FuzzReplay(f *testing.F) {
	recs := []Record{
		{Op: OpSet, Key: "a", Value: []byte("1")},
		{Op: OpSet, Key: "b", ExpiresAt: 5, Value: []byte("22")},
		{Op: OpDelete, Key: "a"},
	}
	log := AppendHeader(nil)
	for _, r := range recs {
		var err error
		if log, err = Append(log, r); err != nil {
			f.Fatal(err)
		}
	}
	f.Add(log)
	f.Add(log[:len(log)-3])
	f.Add(append(append([]byte(nil), log...), make([]byte, 20)...))
	f.Add(append(append([]byte(nil), log...), 0, 0, 0, 1))
	f.Add(AppendHeader(nil))
	f.Add(AppendHeader(nil)[:5])
	f.Add([]byte{})
	f.Add(append(append([]byte(nil), log...), partialFrame(22, []byte{1, 0, 0, 0, 0})...))
	flipped := append([]byte(nil), log...)
	flipped[len(flipped)-2] ^= 0x10
	f.Add(flipped)

	f.Fuzz(func(t *testing.T, data []byte) {
		var got []Record
		res, err := Replay(bytes.NewReader(data), func(r Record) error { got = append(got, r); return nil })
		if err != nil {
			var ce *CorruptionError
			if !errors.As(err, &ce) || ce.Offset < 0 || ce.Offset > int64(len(data)) {
				t.Fatalf("unexpected error %v", err)
			}
			return
		}
		if res.NeedsHeader {
			if len(got) != 0 || len(data) >= HeaderSize || !bytes.HasPrefix(AppendHeader(nil), data) {
				t.Fatalf("NeedsHeader for %x", data)
			}
			return
		}
		if res.ValidEnd < int64(HeaderSize) || res.ValidEnd > int64(len(data)) || res.Records != len(got) {
			t.Fatalf("bad summary %+v for %d bytes", res, len(data))
		}
		canonical := AppendHeader(nil)
		for _, r := range got {
			var aerr error
			if canonical, aerr = Append(canonical, r); aerr != nil {
				t.Fatalf("delivered record %+v cannot be re-encoded: %v", r, aerr)
			}
		}
		if !bytes.Equal(canonical, data[:res.ValidEnd]) {
			t.Fatalf("accepted prefix is not the canonical encoding of the delivered records")
		}
		if res.Torn == nil {
			if res.ValidEnd != int64(len(data)) {
				t.Fatalf("no torn tail reported but %d bytes were not accepted", int64(len(data))-res.ValidEnd)
			}
		} else if res.Torn.Offset != res.ValidEnd || res.Torn.Bytes != int64(len(data))-res.ValidEnd || res.Torn.Bytes <= 0 {
			t.Fatalf("inconsistent torn tail %+v for %+v", res.Torn, res)
		}

		var again []Record
		res2, err := Replay(bytes.NewReader(data[:res.ValidEnd]), func(r Record) error { again = append(again, r); return nil })
		if err != nil || res2.Torn != nil || res2.ValidEnd != res.ValidEnd || len(again) != len(got) {
			t.Fatalf("replaying the accepted prefix differs: %+v, %v", res2, err)
		}
		for i := range got {
			if !sameRecord(got[i], again[i]) {
				t.Fatalf("record %d differs on the second replay", i)
			}
		}
	})
}
