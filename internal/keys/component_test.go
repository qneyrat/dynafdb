// Tests of the ordered components, hash and range helpers.

package keys

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/types"
)

type orderGolden struct {
	S       []string `json:"S"`
	BBase64 []string `json:"B_base64"`
	N       []string `json:"N"`
}

func loadGolden(t *testing.T) orderGolden {
	t.Helper()
	raw, err := os.ReadFile("testdata/order.golden.json")
	if err != nil {
		t.Fatal(err)
	}
	var g orderGolden
	if err := json.Unmarshal(raw, &g); err != nil {
		t.Fatal(err)
	}
	return g
}

// sortedByEncoding shuffles vals, sorts them by their encoding and returns the order.
func sortedByEncoding[T any](vals []T, enc func(T) []byte) []T {
	out := slices.Clone(vals)
	r := rand.New(rand.NewPCG(1, 2))
	r.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
	slices.SortFunc(out, func(a, b T) int { return bytes.Compare(enc(a), enc(b)) })
	return out
}

func TestGoldenOrderS(t *testing.T) {
	g := loadGolden(t)
	if len(g.S) < 20 {
		t.Fatalf("golden S too short: %d", len(g.S))
	}
	got := sortedByEncoding(g.S, func(s string) []byte { return AppendS(nil, s) })
	if !slices.Equal(got, g.S) {
		t.Fatalf("S order differs from DynamoDB Local:\n got %q\nwant %q", got, g.S)
	}
}

func TestGoldenOrderB(t *testing.T) {
	g := loadGolden(t)
	var want [][]byte
	for _, s := range g.BBase64 {
		b, err := base64.StdEncoding.DecodeString(s)
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, b)
	}
	got := sortedByEncoding(want, func(b []byte) []byte { return AppendB(nil, b) })
	if !slices.EqualFunc(got, want, bytes.Equal) {
		t.Fatalf("B order differs from DynamoDB Local:\n got %x\nwant %x", got, want)
	}
}

// randBytes draws a short byte string over an alphabet that stresses the escape.
func randBytes(r *rand.Rand, alphabet []byte, maxLen int) []byte {
	n := r.IntN(maxLen + 1)
	b := make([]byte, n)
	for i := range b {
		b[i] = alphabet[r.IntN(len(alphabet))]
	}
	return b
}

func TestBOrderAndRoundTrip(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	alphabet := []byte{0x00, 0x01, 0x61, 0x7F, 0x80, 0xFE, 0xFF}
	for i := 0; i < 20000; i++ {
		a, b := randBytes(r, alphabet, 5), randBytes(r, alphabet, 5)
		ea, eb := AppendB(nil, a), AppendB(nil, b)
		if got, want := bytes.Compare(ea, eb), bytes.Compare(a, b); got != want {
			t.Fatalf("order(%x,%x) = %d, want %d", a, b, got, want)
		}
		// Self-delimiting: decode with a following component.
		buf := AppendUint(slices.Clone(ea), 7)
		v, n, err := DecodeB(buf)
		if err != nil || n != len(ea) || !bytes.Equal(v, a) {
			t.Fatalf("DecodeB(%x) = %x, %d, %v; want %x, %d", buf, v, n, err, a, len(ea))
		}
	}
}

func TestSOrderAndRoundTrip(t *testing.T) {
	r := rand.New(rand.NewPCG(5, 6))
	runesSet := []rune{0, 1, 'a', 'b', 0x7F, 0x80, 'é', 0x7FF, 0x800, 0xFF5E, 0xFFFF, 0x1F600, 0x10FFFF}
	gen := func() string {
		n := r.IntN(5)
		var sb strings.Builder
		for j := 0; j < n; j++ {
			sb.WriteRune(runesSet[r.IntN(len(runesSet))])
		}
		return sb.String()
	}
	for i := 0; i < 20000; i++ {
		a, b := gen(), gen()
		if got, want := bytes.Compare(AppendS(nil, a), AppendS(nil, b)), strings.Compare(a, b); got != want {
			t.Fatalf("order(%q,%q) = %d, want %d", a, b, got, want)
		}
		buf := AppendS(nil, a)
		n0 := len(buf)
		buf = AppendS(buf, b)
		v, n, err := DecodeS(buf)
		if err != nil || n != n0 || v != a {
			t.Fatalf("DecodeS(%x) = %q, %d, %v", buf, v, n, err)
		}
		v, n, err = DecodeS(buf[n0:])
		if err != nil || n != len(buf)-n0 || v != b {
			t.Fatalf("DecodeS second = %q, %d, %v", v, n, err)
		}
		// begins_with prefixes.
		if got, want := bytes.HasPrefix(AppendS(nil, a), AppendSPrefix(nil, b)), strings.HasPrefix(a, b); got != want {
			t.Fatalf("prefix(%q,%q) = %v, want %v", a, b, got, want)
		}
	}
}

func TestBPrefix(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 8))
	alphabet := []byte{0x00, 0x61, 0xFF}
	for i := 0; i < 20000; i++ {
		a, p := randBytes(r, alphabet, 4), randBytes(r, alphabet, 3)
		if got, want := bytes.HasPrefix(AppendB(nil, a), AppendBPrefix(nil, p)), bytes.HasPrefix(a, p); got != want {
			t.Fatalf("prefix(%x,%x) = %v, want %v", a, p, got, want)
		}
	}
}

func TestEmptyValues(t *testing.T) {
	if got := AppendS(nil, ""); !bytes.Equal(got, []byte{CodeS, 0}) {
		t.Fatalf("AppendS(\"\") = %x", got)
	}
	v, n, err := DecodeB([]byte{CodeB, 0})
	if err != nil || n != 2 || v == nil || len(v) != 0 {
		t.Fatalf("DecodeB(empty) = %v, %d, %v", v, n, err)
	}
}

func TestDecodeErrors(t *testing.T) {
	cases := []struct {
		name string
		f    func() error
	}{
		{"S no terminator", func() error { _, _, err := DecodeS([]byte{CodeS, 'a', 0, 0xFF}); return err }},
		{"S wrong code", func() error { _, _, err := DecodeS([]byte{CodeB, 'a', 0}); return err }},
		{"S empty", func() error { _, _, err := DecodeS(nil); return err }},
		{"B no terminator", func() error { _, _, err := DecodeB([]byte{CodeB, 1}); return err }},
		{"KV unknown code", func() error { _, _, err := DecodeKeyValue([]byte{0x05, 0}); return err }},
		{"KV empty", func() error { _, _, err := DecodeKeyValue(nil); return err }},
		{"uint code", func() error { _, _, err := DecodeUint([]byte{0x13}); return err }},
		{"uint code high", func() error { _, _, err := DecodeUint([]byte{CodeUint + 9}); return err }},
		{"uint truncated", func() error { _, _, err := DecodeUint([]byte{CodeUint + 2, 1}); return err }},
		{"uint not minimal", func() error { _, _, err := DecodeUint([]byte{CodeUint + 2, 0, 1}); return err }},
		{"uint empty", func() error { _, _, err := DecodeUint(nil); return err }},
	}
	for _, c := range cases {
		if err := c.f(); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: err = %v, want ErrCorrupt", c.name, err)
		}
	}
}

func TestAppendKeyValueKinds(t *testing.T) {
	for _, av := range []types.AV{types.Bool(true), types.Null(), types.SS("a"), types.L(), {}} {
		if _, err := AppendKeyValue(nil, av); err == nil {
			t.Errorf("AppendKeyValue(%s) succeeded", av.Kind)
		}
	}
	for _, av := range []types.AV{types.S("x\x00y"), types.B([]byte{0, 0xFF})} {
		enc, err := AppendKeyValue([]byte{9}, av)
		if err != nil || enc[0] != 9 {
			t.Fatalf("AppendKeyValue(%v) = %x, %v", av, enc, err)
		}
		got, n, err := DecodeKeyValue(enc[1:])
		if err != nil || n != len(enc)-1 || got.Kind != av.Kind || got.S != av.S || !bytes.Equal(got.B, av.B) {
			t.Fatalf("DecodeKeyValue = %+v, %d, %v", got, n, err)
		}
	}
}

func TestUint(t *testing.T) {
	vals := []uint64{0, 1, 2, 0xFF, 0x100, 0xFFFF, 0x10000, 1 << 32, 1<<56 - 1, 1 << 56, ^uint64(0)}
	r := rand.New(rand.NewPCG(9, 10))
	for i := 0; i < 2000; i++ {
		vals = append(vals, r.Uint64()>>r.UintN(64))
	}
	for _, a := range vals {
		ea := AppendUint(nil, a)
		if ea[0] == 0xFF {
			t.Fatalf("uint %d starts with 0xFF", a)
		}
		v, n, err := DecodeUint(append(slices.Clone(ea), CodeS))
		if err != nil || n != len(ea) || v != a {
			t.Fatalf("DecodeUint(%x) = %d, %d, %v", ea, v, n, err)
		}
		for _, b := range vals[:20] {
			eb := AppendUint(nil, b)
			want := 0
			if a < b {
				want = -1
			} else if a > b {
				want = 1
			}
			if got := bytes.Compare(ea, eb); got != want {
				t.Fatalf("order(%d,%d) = %d, want %d", a, b, got, want)
			}
		}
	}
	if got := AppendUint(nil, 0); !bytes.Equal(got, []byte{0x14}) {
		t.Fatalf("AppendUint(0) = %x", got)
	}
	if got := AppendUint(nil, 0x1234); !bytes.Equal(got, []byte{0x16, 0x12, 0x34}) {
		t.Fatalf("AppendUint(0x1234) = %x", got)
	}
	if got := AppendTag([]byte{1}, TagItem); !bytes.Equal(got, []byte{1, 'i'}) {
		t.Fatalf("AppendTag = %x", got)
	}
}

// The hash is part of the on-disk format: these vectors must never change.
func TestHash32Vectors(t *testing.T) {
	cases := []struct {
		in   []byte
		want uint32
	}{
		{nil, 0x811c9dc5},
		{[]byte("a"), 0xe40c292c},
		{[]byte("foobar"), 0xbf9cf968},
		{AppendS(nil, "user#1"), 0x46441702},
		{AppendS(nil, ""), 0x5d7b8c9f},
		{AppendS(nil, "a\x00b"), 0xbe3451bb},
		{AppendB(nil, []byte{0}), 0x25f20293},
		{AppendB(nil, []byte{0xFF}), 0x558c502b},
	}
	for _, c := range cases {
		if got := Hash32(c.in); got != c.want {
			t.Errorf("Hash32(%x) = %#x, want %#x", c.in, got, c.want)
		}
	}
	if got := AppendHash32([]byte{7}, 0x01020304); !bytes.Equal(got, []byte{7, 1, 2, 3, 4}) {
		t.Fatalf("AppendHash32 = %x", got)
	}
}

func TestStrinc(t *testing.T) {
	cases := []struct{ in, want []byte }{
		{[]byte{1}, []byte{2}},
		{[]byte{1, 0xFF}, []byte{2}},
		{[]byte{1, 0xFE, 0xFF, 0xFF}, []byte{1, 0xFF}},
		{[]byte("ab"), []byte("ac")},
	}
	for _, c := range cases {
		in := slices.Clone(c.in)
		got, err := Strinc(in)
		if err != nil || !bytes.Equal(got, c.want) || !bytes.Equal(in, c.in) {
			t.Errorf("Strinc(%x) = %x, %v (input now %x)", c.in, got, err, in)
		}
	}
	for _, in := range [][]byte{nil, {}, {0xFF}, {0xFF, 0xFF}} {
		if _, err := Strinc(in); !errors.Is(err, ErrNoStrinc) {
			t.Errorf("Strinc(%x) err = %v", in, err)
		}
	}
	if _, _, err := PrefixRange([]byte{0xFF}); err == nil {
		t.Error("PrefixRange(FF) succeeded")
	}
	b, e, err := PrefixRange([]byte{5, 0xFF})
	if err != nil || !bytes.Equal(b, []byte{5, 0xFF}) || !bytes.Equal(e, []byte{6}) {
		t.Errorf("PrefixRange = %x %x %v", b, e, err)
	}
	b, e = ComponentRange([]byte{5})
	if !bytes.Equal(b, []byte{5}) || !bytes.Equal(e, []byte{5, 0xFF}) {
		t.Errorf("ComponentRange = %x %x", b, e)
	}
}
