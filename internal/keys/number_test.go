// Tests of number (N) key components; they need package number implemented.

package keys

import (
	"bytes"
	"encoding/hex"
	"slices"
	"testing"

	"github.com/qneyrat/dynafdb/internal/number"
	"github.com/qneyrat/dynafdb/internal/types"
)

// requireNumber skips when package number still panics on TODO.
func requireNumber(t *testing.T) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Skipf("package number not implemented yet: %v", r)
		}
	}()
	_ = number.MustParse("1").AppendOrdered(nil)
}

func TestGoldenOrderN(t *testing.T) {
	requireNumber(t)
	g := loadGolden(t)
	if len(g.N) < 20 {
		t.Fatalf("golden N too short: %d", len(g.N))
	}
	got := sortedByEncoding(g.N, func(s string) []byte { return AppendN(nil, number.MustParse(s)) })
	if !slices.Equal(got, g.N) {
		t.Fatalf("N order differs from DynamoDB Local:\n got %q\nwant %q", got, g.N)
	}
}

// AppendN bytes and their h32 are on-disk format (they include
// number.AppendOrdered): a change in package number must fail here.
func TestNVectors(t *testing.T) {
	requireNumber(t)
	cases := []struct {
		in, enc string
		h32     uint32
	}{
		{"0", "4002", 0x8ed7fa67},
		{"1", "4003820b00", 0x8c3f3c11},
		{"-1.5", "40017defff", 0x172c02f3},
		{"1E-130", "4003000b00", 0xb9adbe0f},
		{"-1E-130", "4001fff4ff", 0xc88a5bca},
		{"123.45", "4003840d233300", 0x11d1a0f7},
		{"9.9999999999999999999999999999999999999E+125", "4003ff6464646464646464646464646464646464646400", 0xc799945d},
	}
	for _, c := range cases {
		enc := AppendN(nil, number.MustParse(c.in))
		if got := hex.EncodeToString(enc); got != c.enc {
			t.Errorf("AppendN(%s) = %s, want %s", c.in, got, c.enc)
		}
		if got := Hash32(enc); got != c.h32 {
			t.Errorf("Hash32(AppendN(%s)) = %#x, want %#x", c.in, got, c.h32)
		}
	}
}

func TestNRoundTrip(t *testing.T) {
	requireNumber(t)
	for _, s := range append(loadGolden(t).N, "0", "1", "-1", "3.14") {
		d := number.MustParse(s)
		enc := AppendN(nil, d)
		buf := AppendUint(slices.Clone(enc), 1)
		got, n, err := DecodeN(buf)
		if err != nil || n != len(enc) || got.Cmp(d) != 0 {
			t.Fatalf("DecodeN(%s) = %v, %d, %v", s, got.Canonical(), n, err)
		}
		av, n, err := DecodeKeyValue(buf)
		if err != nil || n != len(enc) || av.Kind != types.KindN || av.N != d.Canonical() {
			t.Fatalf("DecodeKeyValue(%s) = %+v, %d, %v", s, av, n, err)
		}
		kv, err := AppendKeyValue(nil, types.N(d.Canonical()))
		if err != nil || !bytes.Equal(kv, enc) {
			t.Fatalf("AppendKeyValue(N %s) = %x, %v; want %x", s, kv, err, enc)
		}
	}
	if _, err := AppendKeyValue(nil, types.N("not a number")); err == nil {
		t.Fatal("invalid N accepted")
	}
}

func TestNumberSortKey(t *testing.T) {
	requireNumber(t)
	ks := types.KeySchema{PartitionKey: "pk", PartitionKind: types.KindN, SortKey: "sk", SortKind: types.KindN}
	nums := loadGolden(t).N // ascending
	var keys [][]byte
	for _, n := range nums {
		k, err := ItemKey(tablePrefix, ks, types.Item{"pk": types.N("7"), "sk": types.N(number.MustParse(n).Canonical())}, 0)
		if err != nil {
			t.Fatal(err)
		}
		got, _, err := DecodeItemKey(tablePrefix, ks, k)
		if err != nil || got["sk"].N != number.MustParse(n).Canonical() || got["pk"].N != "7" {
			t.Fatalf("DecodeItemKey(%s) = %v, %v", n, got, err)
		}
		keys = append(keys, k)
	}
	if !slices.IsSortedFunc(keys, bytes.Compare) {
		t.Fatal("N sort keys out of numeric order")
	}
	// Each item range holds exactly its own key (N encoding is prefix-free).
	for idx, n := range nums {
		b, e, err := ItemRange(tablePrefix, ks, types.Item{"pk": types.N("7"), "sk": types.N(number.MustParse(n).Canonical())})
		if err != nil {
			t.Fatal(err)
		}
		if i, j := inRange(keys, b, e); i != idx || j != idx+1 {
			t.Fatalf("ItemRange(sk=%s) = [%d, %d), want [%d, %d)", n, i, j, idx, idx+1)
		}
	}
	pp, err := PartitionPrefix(tablePrefix, types.N("7"))
	if err != nil {
		t.Fatal(err)
	}
	mid := nums[len(nums)/2]
	b, e, err := SortKeyRange(pp, SortGT, types.N(number.MustParse(mid).Canonical()), types.AV{})
	if err != nil {
		t.Fatal(err)
	}
	if i, j := inRange(keys, b, e); i != len(nums)/2+1 || j != len(nums) {
		t.Fatalf("sk > %s: [%d, %d)", mid, i, j)
	}
	if _, _, err := SortKeyRange(pp, SortBeginsWith, types.N("1"), types.AV{}); err == nil {
		t.Fatal("begins_with on N accepted")
	}
}
