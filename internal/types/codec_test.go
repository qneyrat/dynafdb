// Tests of the binary item codec: round trips, determinism, rejection of
// corrupt input, and a native fuzz test that DecodeItem never panics.

package types

import (
	"bytes"
	"encoding/json"
	"errors"
	"testing"
)

func sampleItems(t testing.TB) []Item {
	t.Helper()
	srcs := []string{
		`{}`,
		`{"pk":{"S":"k"}}`,
		`{"pk":{"S":"é€😀"},"n":{"N":"-12.5e3"},"b":{"B":"AQID"},"e":{"B":""},"s":{"S":""}}`,
		`{"ss":{"SS":["b","a",""]},"ns":{"NS":["1","-0.5","1e100"]},"bs":{"BS":["AQ==","AQID",""]}}`,
		`{"t":{"BOOL":true},"f":{"BOOL":false},"z":{"NULL":true}}`,
		`{"l":{"L":[]},"m":{"M":{}},"x":{"L":[{"M":{"b":{"S":"1"},"a":{"L":[{"N":"0"},{"NULL":true}]}}},{"SS":["q"]}]}}`,
	}
	var out []Item
	for _, s := range srcs {
		it, err := ParseItem([]byte(s))
		if err != nil {
			t.Fatalf("%s: %v", s, err)
		}
		out = append(out, it)
	}
	// 31 levels of nesting, the maximum.
	v := S("leaf")
	for range MaxNesting {
		v = M(map[string]AV{"m": v})
	}
	out = append(out, Item{"deep": v})
	return out
}

func TestCodecRoundTrip(t *testing.T) {
	for _, it := range sampleItems(t) {
		enc := EncodeItem(it)
		if enc[0] != CodecVersion {
			t.Fatalf("version byte %#x", enc[0])
		}
		got, err := DecodeItem(enc)
		if err != nil {
			t.Fatalf("%v: %v", it, err)
		}
		if !EqualItems(it, got) {
			t.Fatalf("round trip: %v != %v", it, got)
		}
		if again := EncodeItem(got); !bytes.Equal(again, enc) {
			t.Fatalf("re-encoding differs")
		}
		// Every strict prefix is rejected without panicking.
		for i := range len(enc) {
			if _, err := DecodeItem(enc[:i]); err == nil {
				t.Fatalf("prefix %d of %x accepted", i, enc)
			}
		}
		if _, err := DecodeItem(append(bytes.Clone(enc), 0)); err == nil {
			t.Fatalf("trailing byte accepted")
		}
	}
}

func TestCodecDeterministic(t *testing.T) {
	a := Item{}
	b := Item{}
	names := []string{"z", "a", "m", "aa", "é", "A"}
	for i, n := range names {
		a[n] = M(map[string]AV{"y": S(n), "x": N("1")})
		b[names[len(names)-1-i]] = M(map[string]AV{"x": N("1"), "y": S(names[len(names)-1-i])})
	}
	ea, eb := EncodeItem(a), EncodeItem(b)
	if !bytes.Equal(ea, eb) {
		t.Fatalf("same item, different encodings:\n%x\n%x", ea, eb)
	}
}

func TestCodecGolden(t *testing.T) {
	// The stored format: changing it needs a new CodecVersion.
	it := Item{"a": S("x"), "b": N("-1.5"), "c": L(Bool(true), Null()), "d": M(map[string]AV{"k": BS([]byte{1})})}
	want := []byte{
		0x01, 4,
		1, 'a', tagS, 1, 'x',
		1, 'b', tagN, 4, '-', '1', '.', '5',
		1, 'c', tagL, 2, tagTrue, tagNULL,
		1, 'd', tagM, 1, 1, 'k', tagBS, 1, 1, 0x01,
	}
	if got := EncodeItem(it); !bytes.Equal(got, want) {
		t.Fatalf("encoding\n got %x\nwant %x", got, want)
	}
}

func TestCodecRejects(t *testing.T) {
	for name, in := range map[string][]byte{
		"empty":           {},
		"version":         {0x02, 0},
		"unknown tag":     {1, 1, 1, 'a', 0x7F},
		"tag zero":        {1, 1, 1, 'a', 0},
		"empty name":      {1, 1, 0, tagNULL},
		"unsorted":        {1, 2, 1, 'b', tagNULL, 1, 'a', tagNULL},
		"duplicate":       {1, 2, 1, 'a', tagNULL, 1, 'a', tagNULL},
		"empty set":       {1, 1, 1, 'a', tagSS, 0},
		"noncanonical N":  {1, 1, 1, 'a', tagN, 3, '1', '.', '0'},
		"invalid N":       {1, 1, 1, 'a', tagN, 1, 'x'},
		"empty N":         {1, 1, 1, 'a', tagN, 0},
		"bad NS":          {1, 1, 1, 'a', tagNS, 1, 2, '0', '1'},
		"huge count":      {1, 0xFF, 0xFF, 0xFF, 0xFF, 0x0F},
		"huge length":     {1, 1, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01},
		"overlong varint": {1, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01},
		"huge list":       {1, 1, 1, 'a', tagL, 0xFF, 0xFF, 0x03},
		"non-minimal":     {1, 0x80, 0x00},
	} {
		_, err := DecodeItem(in)
		if err == nil {
			t.Errorf("%s: accepted", name)
		}
		if name == "version" && !errors.Is(err, ErrVersion) {
			t.Errorf("version: %v", err)
		}
	}
	// Nesting beyond the decoder's limit.
	deep := []byte{1, 1, 1, 'a'}
	for range maxDecodeDepth + 1 {
		deep = append(deep, tagL, 1)
	}
	deep = append(deep, tagNULL)
	if _, err := DecodeItem(deep); err == nil {
		t.Errorf("too deep accepted")
	}
}

func FuzzDecodeItem(f *testing.F) {
	for _, it := range sampleItems(f) {
		f.Add(EncodeItem(it))
	}
	f.Add([]byte{1})
	f.Add([]byte{1, 1, 1, 'a', tagL, 3, tagNULL, tagTrue, tagM, 0})
	f.Fuzz(func(t *testing.T, data []byte) {
		it, err := DecodeItem(data)
		if err != nil {
			return
		}
		// Accepted input is exactly what EncodeItem produces.
		if enc := EncodeItem(it); !bytes.Equal(enc, data) {
			t.Fatalf("decode/encode not identity:\n in %x\nout %x", data, enc)
		}
		if _, err := json.Marshal(it); err != nil {
			t.Fatalf("decoded item does not marshal: %v", err)
		}
	})
}
