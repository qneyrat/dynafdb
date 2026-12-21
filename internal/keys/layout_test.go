// Tests of the table layout: tuple order, range exclusivity, decoding,
// sort-key conditions, indexes, TTL, markers and tokens.

package keys

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sort"
	"testing"

	"github.com/qneyrat/dynafdb/internal/types"
)

var (
	tablePrefix = []byte{0x15, 0x2A, 0x07} // stand-in for a directory layer prefix
	ksB         = types.KeySchema{PartitionKey: "pk", PartitionKind: types.KindS, SortKey: "sk", SortKind: types.KindB}
	ksHashOnly  = types.KeySchema{PartitionKey: "pk", PartitionKind: types.KindB}
)

// allBytes returns every byte string of length 1..maxLen over alphabet.
func allBytes(alphabet []byte, maxLen int) [][]byte {
	out := [][]byte{}
	cur := [][]byte{{}}
	for l := 1; l <= maxLen; l++ {
		var next [][]byte
		for _, p := range cur {
			for _, c := range alphabet {
				next = append(next, append(slices.Clone(p), c))
			}
		}
		out = append(out, next...)
		cur = next
	}
	return out
}

// inRange returns the indices [i, j) of sorted keys inside [begin, end).
func inRange(sorted [][]byte, begin, end []byte) (int, int) {
	i := sort.Search(len(sorted), func(k int) bool { return bytes.Compare(sorted[k], begin) >= 0 })
	j := sort.Search(len(sorted), func(k int) bool { return bytes.Compare(sorted[k], end) >= 0 })
	if j < i {
		j = i
	}
	return i, j
}

// Concatenated components keep tuple order and component ranges are exact,
// even for values that extend each other with 0x00 and 0xFF bytes. No hash is
// involved here, so this covers h32 collisions.
func TestTupleOrderAndComponentRanges(t *testing.T) {
	vals := allBytes([]byte{0x00, 0x61, 0xFF}, 3)
	type tup struct {
		a, b  []byte
		chunk uint64
		key   []byte
	}
	var tups []tup
	for _, a := range vals {
		for _, b := range vals {
			for c := uint64(0); c < 2; c++ {
				k := AppendUint(AppendB(AppendB(nil, a), b), c)
				tups = append(tups, tup{a, b, c, k})
			}
		}
	}
	slices.SortFunc(tups, func(x, y tup) int { return bytes.Compare(x.key, y.key) })
	for i := 1; i < len(tups); i++ {
		x, y := tups[i-1], tups[i]
		c := cmp.Or(bytes.Compare(x.a, y.a), bytes.Compare(x.b, y.b), cmp.Compare(x.chunk, y.chunk))
		if c >= 0 {
			t.Fatalf("byte order != tuple order: (%x,%x,%d) before (%x,%x,%d)", x.a, x.b, x.chunk, y.a, y.b, y.chunk)
		}
	}
	sorted := make([][]byte, len(tups))
	for i, x := range tups {
		sorted[i] = x.key
		a, n, err := DecodeB(x.key)
		b, m, err2 := DecodeB(x.key[n:])
		c, _, err3 := DecodeUint(x.key[n+m:])
		if err != nil || err2 != nil || err3 != nil || !bytes.Equal(a, x.a) || !bytes.Equal(b, x.b) || c != x.chunk {
			t.Fatalf("decode %x = %x %x %d (%v %v %v)", x.key, a, b, c, err, err2, err3)
		}
	}
	for _, x := range tups {
		// (a, b) range: exactly the chunks of (a, b).
		rb, re := ComponentRange(AppendB(AppendB(nil, x.a), x.b))
		i, j := inRange(sorted, rb, re)
		for k := i; k < j; k++ {
			if !bytes.Equal(tups[k].a, x.a) || !bytes.Equal(tups[k].b, x.b) {
				t.Fatalf("range of (%x,%x) holds (%x,%x)", x.a, x.b, tups[k].a, tups[k].b)
			}
		}
		if j-i != 2 {
			t.Fatalf("range of (%x,%x) holds %d keys, want 2", x.a, x.b, j-i)
		}
		// (a) range: exactly the keys whose first component is a.
		rb, re = ComponentRange(AppendB(nil, x.a))
		i, j = inRange(sorted, rb, re)
		if j-i != 2*len(vals) {
			t.Fatalf("range of (%x) holds %d keys, want %d", x.a, j-i, 2*len(vals))
		}
		for k := i; k < j; k++ {
			if !bytes.Equal(tups[k].a, x.a) {
				t.Fatalf("range of (%x) holds (%x)", x.a, tups[k].a)
			}
		}
	}
}

func item(pk string, sk []byte) types.Item {
	return types.Item{"pk": types.S(pk), "sk": types.B(sk), "other": types.S("ignored")}
}

func mustItemKey(t *testing.T, ks types.KeySchema, it types.Item, chunk int) []byte {
	t.Helper()
	k, err := ItemKey(tablePrefix, ks, it, chunk)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func TestItemKeyLayout(t *testing.T) {
	it := item("user#1", []byte{0x00, 0xFF})
	k := mustItemKey(t, ksB, it, 3)
	want := slices.Concat(tablePrefix, []byte{'i', 0x46, 0x44, 0x17, 0x02}, AppendS(nil, "user#1"),
		[]byte{CodeB, 0x00, 0xFF, 0xFF, 0x00}, []byte{CodeUint + 1, 3})
	if !bytes.Equal(k, want) {
		t.Fatalf("ItemKey = %x\n      want %x", k, want)
	}
	got, chunk, err := DecodeItemKey(tablePrefix, ksB, k)
	if err != nil || chunk != 3 || len(got) != 2 || got["pk"].S != "user#1" || !bytes.Equal(got["sk"].B, []byte{0, 0xFF}) {
		t.Fatalf("DecodeItemKey = %v, %d, %v", got, chunk, err)
	}
}

func TestItemPrefixAndRanges(t *testing.T) {
	sks := allBytes([]byte{0x00, 0x61, 0xFF}, 3)
	pks := []string{"a", "a\x00", "b", ""}
	type entry struct {
		pk    string
		sk    []byte
		chunk int
		key   []byte
	}
	var all []entry
	for _, pk := range pks {
		for _, sk := range sks {
			it := item(pk, sk)
			prefix, err := ItemPrefix(tablePrefix, ksB, it)
			if err != nil {
				t.Fatal(err)
			}
			for c := 0; c < 3; c++ {
				k := mustItemKey(t, ksB, it, c)
				if !bytes.HasPrefix(k, prefix) {
					t.Fatalf("ItemPrefix %x is not a prefix of chunk key %x", prefix, k)
				}
				all = append(all, entry{pk, sk, c, k})
			}
		}
	}
	slices.SortFunc(all, func(x, y entry) int { return bytes.Compare(x.key, y.key) })
	sorted := make([][]byte, len(all))
	for i, e := range all {
		sorted[i] = e.key
	}
	// Inside a partition, byte order is (sk, chunk) order.
	for i := 1; i < len(all); i++ {
		x, y := all[i-1], all[i]
		if x.pk == y.pk && cmp.Or(bytes.Compare(x.sk, y.sk), cmp.Compare(x.chunk, y.chunk)) >= 0 {
			t.Fatalf("order inside partition %q: %x/%d before %x/%d", x.pk, x.sk, x.chunk, y.sk, y.chunk)
		}
	}
	for _, e := range all {
		b, en, err := ItemRange(tablePrefix, ksB, item(e.pk, e.sk))
		if err != nil {
			t.Fatal(err)
		}
		i, j := inRange(sorted, b, en)
		if j-i != 3 {
			t.Fatalf("ItemRange(%q,%x) holds %d keys", e.pk, e.sk, j-i)
		}
		for k := i; k < j; k++ {
			if all[k].pk != e.pk || !bytes.Equal(all[k].sk, e.sk) {
				t.Fatalf("ItemRange(%q,%x) holds %q,%x", e.pk, e.sk, all[k].pk, all[k].sk)
			}
		}
		b, en, err = PartitionRange(tablePrefix, types.S(e.pk))
		if err != nil {
			t.Fatal(err)
		}
		i, j = inRange(sorted, b, en)
		if j-i != 3*len(sks) {
			t.Fatalf("PartitionRange(%q) holds %d keys", e.pk, j-i)
		}
		for k := i; k < j; k++ {
			if all[k].pk != e.pk {
				t.Fatalf("PartitionRange(%q) holds %q", e.pk, all[k].pk)
			}
		}
	}
}

// findCollision returns two distinct string partition keys with the same h32.
func findCollision(t *testing.T) (string, string) {
	t.Helper()
	r := rand.New(rand.NewPCG(11, 12))
	seen := map[uint32]string{}
	for i := 0; i < 2_000_000; i++ {
		s := fmt.Sprintf("p%x", r.Uint64())
		h := Hash32(AppendS(nil, s))
		if o, ok := seen[h]; ok && o != s {
			return o, s
		}
		seen[h] = s
	}
	t.Fatal("no h32 collision found")
	return "", ""
}

func TestPartitionRangeWithHashCollision(t *testing.T) {
	p1, p2 := findCollision(t)
	ks := types.KeySchema{PartitionKey: "pk", PartitionKind: types.KindS, SortKey: "sk", SortKind: types.KindS}
	var keys [][]byte
	owner := map[string]string{}
	for _, pk := range []string{p1, p2} {
		for _, sk := range []string{"", "a", "\x00", "z"} {
			k, err := ItemKey(tablePrefix, ks, types.Item{"pk": types.S(pk), "sk": types.S(sk)}, 0)
			if err != nil {
				t.Fatal(err)
			}
			keys = append(keys, k)
			owner[string(k)] = pk
		}
	}
	slices.SortFunc(keys, bytes.Compare)
	for _, pk := range []string{p1, p2} {
		b, e, err := PartitionRange(tablePrefix, types.S(pk))
		if err != nil {
			t.Fatal(err)
		}
		i, j := inRange(keys, b, e)
		if j-i != 4 {
			t.Fatalf("PartitionRange(%q) holds %d keys", pk, j-i)
		}
		for k := i; k < j; k++ {
			if owner[string(keys[k])] != pk {
				t.Fatalf("PartitionRange(%q) holds a key of %q", pk, owner[string(keys[k])])
			}
		}
	}
}

func TestHashOnlyTable(t *testing.T) {
	it := types.Item{"pk": types.B([]byte{1, 0})}
	k := mustItemKey(t, ksHashOnly, it, 0)
	p, err := ItemPrefix(tablePrefix, ksHashOnly, it)
	if err != nil || !bytes.Equal(k, append(p, CodeUint)) {
		t.Fatalf("ItemKey %x, prefix %x, %v", k, p, err)
	}
	got, c, err := DecodeItemKey(tablePrefix, ksHashOnly, k)
	if err != nil || c != 0 || len(got) != 1 || !bytes.Equal(got["pk"].B, []byte{1, 0}) {
		t.Fatalf("DecodeItemKey = %v %d %v", got, c, err)
	}
	pr, _, err := PartitionRange(tablePrefix, types.B([]byte{1, 0}))
	if err != nil || !bytes.Equal(pr, p) {
		t.Fatalf("PartitionRange begin %x != ItemPrefix %x (%v)", pr, p, err)
	}
}

func TestKeySchemaErrors(t *testing.T) {
	cases := []types.Item{
		{"sk": types.B([]byte{1})},                        // missing pk
		{"pk": types.S("a")},                              // missing sk
		{"pk": types.N("1"), "sk": types.B([]byte{1})},    // pk wrong kind
		{"pk": types.S("a"), "sk": types.S("x")},          // sk wrong kind
		{"pk": types.SS("a"), "sk": types.B([]byte{0x1})}, // set
	}
	for _, it := range cases {
		if _, err := ItemKey(tablePrefix, ksB, it, 0); !errors.Is(err, ErrKeySchema) {
			t.Errorf("ItemKey(%v) err = %v, want ErrKeySchema", it, err)
		}
		if _, err := TTLKey(tablePrefix, ksB, it, 1); !errors.Is(err, ErrKeySchema) {
			t.Errorf("TTLKey(%v) err = %v, want ErrKeySchema", it, err)
		}
	}
	if _, err := ItemKey(tablePrefix, ksB, item("a", []byte{1}), -1); err == nil {
		t.Error("negative chunk accepted")
	}
	if _, err := PartitionPrefix(tablePrefix, types.Bool(true)); err == nil {
		t.Error("BOOL partition key accepted")
	}
}

func TestDecodeItemKeyErrors(t *testing.T) {
	k := mustItemKey(t, ksB, item("user#1", []byte{7}), 0)
	tampered := slices.Clone(k)
	tampered[len(tablePrefix)+1] ^= 1 // flip a hash bit
	cases := map[string][]byte{
		"trailing":   append(slices.Clone(k), 0),
		"truncated":  k[:len(k)-1],
		"hash":       tampered,
		"prefix":     append([]byte{0}, k...),
		"tag":        slices.Concat(tablePrefix, []byte{TagGSI}, k[len(tablePrefix)+1:]),
		"short hash": slices.Concat(tablePrefix, []byte{TagItem, 1, 2}),
	}
	for name, key := range cases {
		if _, _, err := DecodeItemKey(tablePrefix, ksB, key); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: err = %v, want ErrCorrupt", name, err)
		}
	}
	// Schema with a different sort kind.
	ksS := ksB
	ksS.SortKind = types.KindS
	if _, _, err := DecodeItemKey(tablePrefix, ksS, k); !errors.Is(err, ErrCorrupt) {
		t.Errorf("kind mismatch: err = %v", err)
	}
}

// No builder writes into the spare capacity of the caller's table prefix.
func TestTablePrefixNotAliased(t *testing.T) {
	buf := make([]byte, 64)
	for i := range buf {
		buf[i] = 0xEE
	}
	prefix := buf[:3:64]
	copy(prefix, tablePrefix)
	snapshot := slices.Clone(buf)
	it := item("a", []byte{1})
	gks := types.KeySchema{PartitionKey: "sk", PartitionKind: types.KindB}
	lks := types.KeySchema{PartitionKey: "pk", PartitionKind: types.KindS, SortKey: "other", SortKind: types.KindS}
	k1, _ := ItemKey(prefix, ksB, it, 0)
	k1c := slices.Clone(k1)
	_, _ = ItemKey(prefix, ksB, item("zzz", []byte{2, 3, 4}), 5)
	_, _ = ItemPrefix(prefix, ksB, it)
	_, _, _ = ItemRange(prefix, ksB, it)
	_, _, _ = PartitionRange(prefix, types.S("a"))
	_, _, _ = LSIKey(prefix, 1, lks, ksB, it)
	_, _, _ = GSIKey(prefix, 2, gks, ksB, it)
	_, _ = TTLKey(prefix, ksB, it, 99)
	_, _ = StreamKey(prefix, 1, 2, 3, 0)
	_ = MarkerKey(prefix, []byte("req"))
	_ = TokenKey(prefix, "tok")
	_, _ = SpaceRange(prefix, TagItem)
	_, _, _ = SegmentRange(prefix, 1, 3)
	_, _, _ = PrefixRange(prefix)
	_, _ = ComponentRange(prefix)
	if !bytes.Equal(buf, snapshot) {
		t.Fatalf("table prefix buffer modified:\n%x\n%x", buf, snapshot)
	}
	if !bytes.Equal(k1, k1c) {
		t.Fatal("first key modified by later builds")
	}
}

// Returned keys and prefixes have no spare capacity: appending two different
// suffixes to the same returned prefix never aliases.
func TestResultsHaveNoSpareCapacity(t *testing.T) {
	it := item("a", []byte{1})
	it["g"] = types.S("G")
	gks := types.KeySchema{PartitionKey: "g", PartitionKind: types.KindS}
	lks := types.KeySchema{PartitionKey: "pk", PartitionKind: types.KindS, SortKey: "g", SortKind: types.KindS}
	var out [][]byte
	add := func(b ...[]byte) { out = append(out, b...) }
	ip, _ := ItemPrefix(tablePrefix, ksB, it)
	ik, _ := ItemKey(tablePrefix, ksB, it, 1)
	pp, _ := PartitionPrefix(tablePrefix, types.S("a"))
	lp, _ := LSIPartitionPrefix(tablePrefix, 1, types.S("a"))
	gp, _ := GSIPartitionPrefix(tablePrefix, 1, types.S("G"))
	lk, _, _ := LSIKey(tablePrefix, 1, lks, ksB, it)
	gk, _, _ := GSIKey(tablePrefix, 1, gks, ksB, it)
	tk, _ := TTLKey(tablePrefix, ksB, it, 5)
	sk, _ := StreamKey(tablePrefix, 1, 2, 3, 0)
	add(ip, ik, pp, lp, gp, lk, gk, tk, sk, Space(tablePrefix, TagItem), ItemSpace(tablePrefix),
		LSISpace(tablePrefix, 1), GSISpace(tablePrefix, 1), StreamShardPrefix(tablePrefix, 1, 2),
		StreamRecordPrefix(tablePrefix, 1, 2, Versionstamp{}), StreamRecordKey(tablePrefix, 1, 2, Versionstamp{}, 0),
		MarkerKey(tablePrefix, []byte("r")), TokenKey(tablePrefix, "t"))
	for _, op := range []SortOp{SortEQ, SortLT, SortLE, SortGT, SortGE, SortBetween, SortBeginsWith} {
		b, e, _ := SortKeyRange(pp, op, types.B([]byte{1}), types.B([]byte{2}))
		add(b, e)
	}
	b, e, _ := SegmentRange(tablePrefix, 1, 3)
	add(b, e)
	b, e = TTLExpiredRange(tablePrefix, 1, 10)
	add(b, e)
	for i, b := range out {
		if cap(b) != len(b) {
			t.Errorf("result %d (%x): cap %d > len %d", i, b, cap(b), len(b))
		}
	}
	k0, k1 := AppendUint(ip, 0), AppendUint(ip, 1)
	if bytes.Equal(k0, k1) {
		t.Fatal("appends to ItemPrefix alias")
	}
}

func TestSortKeyRange(t *testing.T) {
	sks := allBytes([]byte{0x00, 0x61, 0xFF}, 3)
	var keys [][]byte
	skOf := map[string][]byte{}
	for _, pk := range []string{"p", "q"} {
		for _, sk := range sks {
			for c := 0; c < 2; c++ {
				k := mustItemKey(t, ksB, item(pk, sk), c)
				keys = append(keys, k)
				if pk == "p" {
					skOf[string(k)] = sk
				}
			}
		}
	}
	slices.SortFunc(keys, bytes.Compare)
	pp, err := PartitionPrefix(tablePrefix, types.S("p"))
	if err != nil {
		t.Fatal(err)
	}
	probe := append(allBytes([]byte{0x00, 0x61, 0xFF}, 2), []byte{0x30}, []byte{0x61, 0x62}, []byte{0xFF, 0xFF, 0xFF, 0xFF})
	ops := []struct {
		op   SortOp
		pred func(sk, v, v2 []byte) bool
	}{
		{SortEQ, func(s, v, _ []byte) bool { return bytes.Equal(s, v) }},
		{SortLT, func(s, v, _ []byte) bool { return bytes.Compare(s, v) < 0 }},
		{SortLE, func(s, v, _ []byte) bool { return bytes.Compare(s, v) <= 0 }},
		{SortGT, func(s, v, _ []byte) bool { return bytes.Compare(s, v) > 0 }},
		{SortGE, func(s, v, _ []byte) bool { return bytes.Compare(s, v) >= 0 }},
		{SortBetween, func(s, v, v2 []byte) bool { return bytes.Compare(s, v) >= 0 && bytes.Compare(s, v2) <= 0 }},
		{SortBeginsWith, func(s, v, _ []byte) bool { return bytes.HasPrefix(s, v) }},
	}
	for _, o := range ops {
		for _, v := range probe {
			for _, v2 := range probe[:12] {
				if o.op != SortBetween && len(v2) > 1 {
					break
				}
				b, e, err := SortKeyRange(pp, o.op, types.B(v), types.B(v2))
				if err != nil {
					t.Fatal(err)
				}
				i, j := inRange(keys, b, e)
				got := 0
				for k := i; k < j; k++ {
					sk, ok := skOf[string(keys[k])]
					if !ok {
						t.Fatalf("op %d v=%x: range leaves the partition", o.op, v)
					}
					if !o.pred(sk, v, v2) {
						t.Fatalf("op %d v=%x v2=%x: range holds sk %x", o.op, v, v2, sk)
					}
					got++
				}
				want := 0
				for _, sk := range sks {
					if o.pred(sk, v, v2) {
						want += 2
					}
				}
				if got != want {
					t.Fatalf("op %d v=%x v2=%x: %d keys, want %d", o.op, v, v2, got, want)
				}
			}
		}
	}
	if _, _, err := SortKeyRange(pp, SortBeginsWith, types.Bool(true), types.AV{}); err == nil {
		t.Error("begins_with on BOOL accepted")
	}
	if _, _, err := SortKeyRange(pp, SortOp(99), types.B(nil), types.AV{}); err == nil {
		t.Error("unknown op accepted")
	}
}

func TestSortKeyRangeBeginsWithString(t *testing.T) {
	ks := types.KeySchema{PartitionKey: "pk", PartitionKind: types.KindS, SortKey: "sk", SortKind: types.KindS}
	sks := []string{"", "a", "a\x00", "a\x00b", "ab", "abc", "a\U0001F600", "b", "\x00"}
	var keys [][]byte
	skOf := map[string]string{}
	for _, sk := range sks {
		k, err := ItemKey(tablePrefix, ks, types.Item{"pk": types.S("p"), "sk": types.S(sk)}, 0)
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, k)
		skOf[string(k)] = sk
	}
	slices.SortFunc(keys, bytes.Compare)
	pp, _ := PartitionPrefix(tablePrefix, types.S("p"))
	for _, p := range []string{"", "a", "a\x00", "ab", "\x00", "c", "a\U0001F600"} {
		b, e, err := SortKeyRange(pp, SortBeginsWith, types.S(p), types.AV{})
		if err != nil {
			t.Fatal(err)
		}
		i, j := inRange(keys, b, e)
		var got, want []string
		for k := i; k < j; k++ {
			got = append(got, skOf[string(keys[k])])
		}
		for _, sk := range sks {
			if len(sk) >= len(p) && sk[:len(p)] == p {
				want = append(want, sk)
			}
		}
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Errorf("begins_with %q: got %q, want %q", p, got, want)
		}
	}
}

func TestLSI(t *testing.T) {
	lks := types.KeySchema{PartitionKey: "pk", PartitionKind: types.KindS, SortKey: "lsk", SortKind: types.KindS}
	mk := func(pk string, sk []byte, lsk string) types.Item {
		it := item(pk, sk)
		it["lsk"] = types.S(lsk)
		return it
	}
	k, ok, err := LSIKey(tablePrefix, 3, lks, ksB, mk("p", []byte{0}, "x"))
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	if !bytes.HasPrefix(k, LSISpace(tablePrefix, 3)) {
		t.Fatalf("LSIKey %x outside LSISpace", k)
	}
	got, err := DecodeLSIKey(tablePrefix, 3, lks, ksB, k)
	if err != nil || got["pk"].S != "p" || got["lsk"].S != "x" || !bytes.Equal(got["sk"].B, []byte{0}) || len(got) != 3 {
		t.Fatalf("DecodeLSIKey = %v, %v", got, err)
	}
	if _, err := DecodeLSIKey(tablePrefix, 4, lks, ksB, k); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("other LSI decoded: %v", err)
	}
	// Order inside a partition: lsk, then table sk.
	type e struct {
		lsk string
		sk  []byte
		key []byte
	}
	var es []e
	for _, lsk := range []string{"", "a", "a\x00", "b"} {
		for _, sk := range allBytes([]byte{0, 0xFF}, 2) {
			k, _, err := LSIKey(tablePrefix, 3, lks, ksB, mk("p", sk, lsk))
			if err != nil {
				t.Fatal(err)
			}
			es = append(es, e{lsk, sk, k})
		}
	}
	slices.SortFunc(es, func(x, y e) int { return bytes.Compare(x.key, y.key) })
	for i := 1; i < len(es); i++ {
		if cmp.Or(cmp.Compare(es[i-1].lsk, es[i].lsk), bytes.Compare(es[i-1].sk, es[i].sk)) >= 0 {
			t.Fatalf("LSI order: %q/%x before %q/%x", es[i-1].lsk, es[i-1].sk, es[i].lsk, es[i].sk)
		}
	}
	b, en, err := LSIPartitionRange(tablePrefix, 3, types.S("p"))
	if err != nil {
		t.Fatal(err)
	}
	for _, x := range es {
		if bytes.Compare(x.key, b) < 0 || bytes.Compare(x.key, en) >= 0 {
			t.Fatalf("LSI key %x outside partition range", x.key)
		}
	}
	// Sparse and invalid.
	if _, ok, err := LSIKey(tablePrefix, 3, lks, ksB, item("p", []byte{0})); ok || err != nil {
		t.Fatalf("sparse LSI: ok=%v err=%v", ok, err)
	}
	bad := mk("p", []byte{0}, "x")
	bad["lsk"] = types.N("1")
	if _, _, err := LSIKey(tablePrefix, 3, lks, ksB, bad); !errors.Is(err, ErrKeySchema) {
		t.Fatalf("mistyped lsk: %v", err)
	}
	if _, _, err := LSIKey(tablePrefix, 3, ksHashOnly, ksB, bad); err == nil {
		t.Fatal("LSI schema without sort key accepted")
	}
}

func TestGSI(t *testing.T) {
	gks := types.KeySchema{PartitionKey: "g", PartitionKind: types.KindS, SortKey: "gs", SortKind: types.KindB}
	gksHash := types.KeySchema{PartitionKey: "sk", PartitionKind: types.KindB} // index on the table sort key
	it := item("p", []byte{9})
	it["g"] = types.S("G")
	it["gs"] = types.B([]byte{0, 1})
	k, ok, err := GSIKey(tablePrefix, 7, gks, ksB, it)
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	got, err := DecodeGSIKey(tablePrefix, 7, gks, ksB, k)
	if err != nil || len(got) != 4 || got["g"].S != "G" || !bytes.Equal(got["gs"].B, []byte{0, 1}) ||
		got["pk"].S != "p" || !bytes.Equal(got["sk"].B, []byte{9}) {
		t.Fatalf("DecodeGSIKey = %v, %v", got, err)
	}
	b, e, err := GSIPartitionRange(tablePrefix, 7, types.S("G"))
	if err != nil || bytes.Compare(k, b) < 0 || bytes.Compare(k, e) >= 0 {
		t.Fatalf("GSI key %x outside [%x, %x) %v", k, b, e, err)
	}
	gp, _ := GSIPartitionPrefix(tablePrefix, 7, types.S("G"))
	b, e, err = SortKeyRange(gp, SortEQ, types.B([]byte{0, 1}), types.AV{})
	if err != nil || bytes.Compare(k, b) < 0 || bytes.Compare(k, e) >= 0 {
		t.Fatalf("GSI key %x outside sort range [%x, %x) %v", k, b, e, err)
	}
	k2, ok, err := GSIKey(tablePrefix, 7, gksHash, ksB, it)
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	got, err = DecodeGSIKey(tablePrefix, 7, gksHash, ksB, k2)
	if err != nil || len(got) != 2 || got["pk"].S != "p" || !bytes.Equal(got["sk"].B, []byte{9}) {
		t.Fatalf("DecodeGSIKey(hash only) = %v, %v", got, err)
	}
	// Sparse: missing gsk or gpk.
	for _, drop := range []string{"g", "gs"} {
		sp := types.Item{}
		for n, v := range it {
			if n != drop {
				sp[n] = v
			}
		}
		if _, ok, err := GSIKey(tablePrefix, 7, gks, ksB, sp); ok || err != nil {
			t.Fatalf("sparse GSI without %s: ok=%v err=%v", drop, ok, err)
		}
	}
	bad := types.Item{"g": types.B(nil), "pk": types.S("p"), "sk": types.B([]byte{1}), "gs": types.B(nil)}
	if _, _, err := GSIKey(tablePrefix, 7, gks, ksB, bad); !errors.Is(err, ErrKeySchema) {
		t.Fatalf("mistyped gpk: %v", err)
	}
	if _, _, err := GSIKey(tablePrefix, 7, gks, ksB, types.Item{"g": types.S("G"), "gs": types.B(nil)}); !errors.Is(err, ErrKeySchema) {
		t.Fatalf("missing table key: %v", err)
	}
}

func TestTTL(t *testing.T) {
	it := item("p", []byte{1})
	h := Hash32(AppendS(nil, "p"))
	k, err := TTLKey(tablePrefix, ksB, it, 1_700_000_000)
	if err != nil {
		t.Fatal(err)
	}
	bucket, exp, got, err := DecodeTTLKey(tablePrefix, ksB, k)
	if err != nil || bucket != TTLBucket(h) || exp != 1_700_000_000 || got["pk"].S != "p" || !bytes.Equal(got["sk"].B, []byte{1}) {
		t.Fatalf("DecodeTTLKey = %d %d %v %v", bucket, exp, got, err)
	}
	if TTLBucket(h) >= TTLBuckets {
		t.Fatal("bucket out of range")
	}
	b, e := TTLBucketRange(tablePrefix, bucket)
	if bytes.Compare(k, b) < 0 || bytes.Compare(k, e) >= 0 {
		t.Fatal("TTL key outside its bucket range")
	}
	for _, c := range []struct {
		now  uint64
		want bool
	}{{0, false}, {1_699_999_999, false}, {1_700_000_000, true}, {1_700_000_001, true}, {^uint64(0), true}} {
		b, e := TTLExpiredRange(tablePrefix, bucket, c.now)
		in := bytes.Compare(k, b) >= 0 && bytes.Compare(k, e) < 0
		if in != c.want {
			t.Errorf("now=%d: expired=%v, want %v", c.now, in, c.want)
		}
	}
	_, e2 := TTLBucketRange(tablePrefix, bucket)
	if _, e := TTLExpiredRange(tablePrefix, bucket, ^uint64(0)); !bytes.Equal(e, e2) {
		t.Error("TTLExpiredRange(max) end != bucket end")
	}
}

func TestMarkerAndToken(t *testing.T) {
	id := []byte{0, 0xFF, 7}
	m := MarkerKey(tablePrefix, id)
	if got, err := DecodeMarkerKey(tablePrefix, m); err != nil || !bytes.Equal(got, id) {
		t.Fatalf("DecodeMarkerKey = %x, %v", got, err)
	}
	b, e := SpaceRange(tablePrefix, TagMarker)
	if bytes.Compare(m, b) < 0 || bytes.Compare(m, e) >= 0 {
		t.Fatal("marker outside its space")
	}
	tok := TokenKey(tablePrefix, "token-1")
	if got, err := DecodeTokenKey(tablePrefix, tok); err != nil || got != "token-1" {
		t.Fatalf("DecodeTokenKey = %q, %v", got, err)
	}
	if _, err := DecodeTokenKey(tablePrefix, m); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("marker decoded as token: %v", err)
	}
	// Subspaces of the table are disjoint and inside the table range.
	tb, te, err := PrefixRange(tablePrefix)
	if err != nil {
		t.Fatal(err)
	}
	tags := []byte{TagItem, TagLSI, TagGSI, TagTTL, TagStream, TagMarker, TagToken}
	seen := map[byte]bool{}
	for _, tag := range tags {
		if seen[tag] {
			t.Fatalf("duplicate tag %q", tag)
		}
		seen[tag] = true
		b, e := SpaceRange(tablePrefix, tag)
		if bytes.Compare(b, tb) < 0 || bytes.Compare(e, te) > 0 {
			t.Fatalf("space %q outside the table range", tag)
		}
	}
}
