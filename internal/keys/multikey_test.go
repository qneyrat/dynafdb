// Tests of multi-attribute GSI entries: identity with single-attribute
// entries, order, decoding, prefixes and ranges.

package keys

import (
	"bytes"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/qneyrat/dynafdb/internal/types"
)

func attrsOf(ks types.KeySchema) (hash, rng []types.KeyAttr) {
	hash = []types.KeyAttr{{Name: ks.PartitionKey, Kind: ks.PartitionKind}}
	if ks.HasSortKey() {
		rng = []types.KeyAttr{{Name: ks.SortKey, Kind: ks.SortKind}}
	}
	return hash, rng
}

// A multi-attribute key with one HASH and at most one RANGE attribute is
// GSIKey's key: existing entries stay readable.
func TestGSIMultiKeyEqualsGSIKey(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	alphabet := []byte{0x00, 0x01, 'a', 0xFE, 0xFF}
	for _, gks := range []types.KeySchema{
		{PartitionKey: "g", PartitionKind: types.KindS, SortKey: "gs", SortKind: types.KindB},
		{PartitionKey: "g", PartitionKind: types.KindB},
		{PartitionKey: "g", PartitionKind: types.KindN, SortKey: "gs", SortKind: types.KindN},
		{PartitionKey: "sk", PartitionKind: types.KindB, SortKey: "pk", SortKind: types.KindS},
	} {
		hash, rng := attrsOf(gks)
		for i := 0; i < 300; i++ {
			it := item(string(randBytes(r, alphabet, 4)), randBytes(r, alphabet, 4))
			it["g"] = randValue(r, gks.PartitionKind)
			it["gs"] = randValue(r, gks.SortKind)
			want, wok, werr := GSIKey(tablePrefix, 3, gks, ksB, it)
			got, gok, gerr := GSIMultiKey(tablePrefix, 3, hash, rng, ksB, it)
			if !bytes.Equal(want, got) || wok != gok || (werr == nil) != (gerr == nil) {
				t.Fatalf("%+v %v: GSIKey %x %v %v, GSIMultiKey %x %v %v", gks, it, want, wok, werr, got, gok, gerr)
			}
			pw, err := GSIPartitionPrefix(tablePrefix, 3, it[gks.PartitionKey])
			if err != nil {
				t.Fatal(err)
			}
			pg, err := GSIMultiPrefix(tablePrefix, 3, []types.AV{it[gks.PartitionKey]}, nil)
			if err != nil || !bytes.Equal(pw, pg) {
				t.Fatalf("GSIMultiPrefix %x, GSIPartitionPrefix %x, %v", pg, pw, err)
			}
			h, err := MultiHash32([]types.AV{it[gks.PartitionKey]})
			enc, _ := AppendKeyValue(nil, it[gks.PartitionKey])
			if err != nil || h != Hash32(enc) {
				t.Fatalf("MultiHash32 %x, want %x, %v", h, Hash32(enc), err)
			}
		}
	}
}

func randValue(r *rand.Rand, k types.Kind) types.AV {
	alphabet := []byte{0x00, 0x01, 'a', 0xFE, 0xFF}
	switch k {
	case types.KindS:
		return types.S(string(randBytes(r, []byte{0x00, 'a', 'b', 0x7F}, 3)))
	case types.KindB:
		return types.B(randBytes(r, alphabet, 3))
	case types.KindN:
		return types.N([]string{"-10", "-1", "0", "1", "2", "10", "100"}[r.IntN(7)])
	}
	return types.AV{}
}

// cmpAV orders values of one kind as DynamoDB does (the test only builds
// the small numbers of randValue).
func cmpAV(a, b types.AV) int {
	switch a.Kind {
	case types.KindS:
		return bytes.Compare([]byte(a.S), []byte(b.S))
	case types.KindB:
		return bytes.Compare(a.B, b.B)
	}
	order := []string{"-10", "-1", "0", "1", "2", "10", "100"}
	return slices.Index(order, a.N) - slices.Index(order, b.N)
}

var (
	multiHash  = []types.KeyAttr{{Name: "h1", Kind: types.KindS}, {Name: "h2", Kind: types.KindN}}
	multiRange = []types.KeyAttr{{Name: "a", Kind: types.KindS}, {Name: "b", Kind: types.KindB}, {Name: "c", Kind: types.KindN}}
)

func randMultiItem(r *rand.Rand) types.Item {
	alphabet := []byte{0x00, 0x01, 'a', 0xFE, 0xFF}
	it := item(string(randBytes(r, alphabet, 3)), randBytes(r, alphabet, 3))
	// Few HASH values, so that partitions hold several entries.
	it["h1"] = types.S([]string{"x", "x\x00", "y"}[r.IntN(3)])
	it["h2"] = types.N([]string{"1", "2"}[r.IntN(2)])
	for _, a := range multiRange {
		it[a.Name] = randValue(r, a.Kind)
	}
	return it
}

// Entries of one partition sort lexicographically over the RANGE values,
// in key schema order, then by the table key; decoding gives the
// attributes back; prefixes and SortKeyRange select exactly the matching
// entries.
func TestGSIMultiKeyOrderAndRanges(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	type entry struct {
		key  []byte
		item types.Item
	}
	var es []entry
	seen := map[string]bool{}
	for i := 0; i < 2000; i++ {
		it := randMultiItem(r)
		k, ok, err := GSIMultiKey(tablePrefix, 9, multiHash, multiRange, ksB, it)
		if err != nil || !ok {
			t.Fatal(ok, err)
		}
		if seen[string(k)] {
			continue
		}
		seen[string(k)] = true
		got, err := DecodeGSIMultiKey(tablePrefix, 9, multiHash, multiRange, ksB, k)
		if err != nil || len(got) != 7 {
			t.Fatalf("decode %x: %v %v", k, got, err)
		}
		for n, v := range got {
			if !types.Equal(v, it[n]) {
				t.Fatalf("decode %x: %s = %v, want %v", k, n, v, it[n])
			}
		}
		es = append(es, entry{k, it})
	}
	slices.SortFunc(es, func(x, y entry) int { return bytes.Compare(x.key, y.key) })
	part := func(it types.Item) string { return it["h1"].S + "|" + it["h2"].N }
	for i := 1; i < len(es); i++ {
		x, y := es[i-1].item, es[i].item
		if part(x) != part(y) {
			continue
		}
		c := 0
		for _, a := range multiRange {
			if c = cmpAV(x[a.Name], y[a.Name]); c != 0 {
				break
			}
		}
		if c > 0 {
			t.Fatalf("entries out of RANGE order: %v before %v", x, y)
		}
		if c == 0 && bytes.Compare(append([]byte(x["pk"].S), x["sk"].B...), append([]byte(y["pk"].S), y["sk"].B...)) == 0 {
			t.Fatalf("duplicate table key %v", x)
		}
	}
	// Prefix of the HASH values and of leading RANGE equalities, then a
	// condition on the next RANGE attribute.
	for trial := 0; trial < 300; trial++ {
		probe := randMultiItem(r)
		hash := []types.AV{probe["h1"], probe["h2"]}
		eq := r.IntN(len(multiRange))
		var rangeEq []types.AV
		for _, a := range multiRange[:eq] {
			rangeEq = append(rangeEq, probe[a.Name])
		}
		p, err := GSIMultiPrefix(tablePrefix, 9, hash, rangeEq)
		if err != nil {
			t.Fatal(err)
		}
		next := multiRange[eq]
		ops := []SortOp{SortEQ, SortLT, SortLE, SortGT, SortGE, SortBetween}
		if next.Kind != types.KindN {
			ops = append(ops, SortBeginsWith)
		}
		op := ops[r.IntN(len(ops))]
		v, v2 := randValue(r, next.Kind), randValue(r, next.Kind)
		if op == SortBetween && cmpAV(v, v2) > 0 {
			v, v2 = v2, v
		}
		var ranges [][2][]byte
		b, e := ComponentRange(p)
		ranges = append(ranges, [2][]byte{b, e})
		b, e, err = SortKeyRange(p, op, v, v2)
		if err != nil {
			t.Fatal(err)
		}
		ranges = append(ranges, [2][]byte{b, e})
		for ri, rg := range ranges {
			for _, en := range es {
				in := bytes.Compare(en.key, rg[0]) >= 0 && bytes.Compare(en.key, rg[1]) < 0
				want := part(en.item) == part(probe)
				for i, a := range multiRange[:eq] {
					want = want && cmpAV(en.item[a.Name], rangeEq[i]) == 0
				}
				if ri == 1 && want {
					x := en.item[next.Name]
					switch op {
					case SortEQ:
						want = cmpAV(x, v) == 0
					case SortLT:
						want = cmpAV(x, v) < 0
					case SortLE:
						want = cmpAV(x, v) <= 0
					case SortGT:
						want = cmpAV(x, v) > 0
					case SortGE:
						want = cmpAV(x, v) >= 0
					case SortBetween:
						want = cmpAV(x, v) >= 0 && cmpAV(x, v2) <= 0
					case SortBeginsWith:
						if x.Kind == types.KindS {
							want = len(x.S) >= len(v.S) && x.S[:len(v.S)] == v.S
						} else {
							want = bytes.HasPrefix(x.B, v.B)
						}
					}
				}
				if in != want {
					t.Fatalf("eq=%d op=%d v=%v v2=%v range %d: entry %v in=%v want %v", eq, op, v, v2, ri, en.item, in, want)
				}
			}
		}
	}
}

func TestGSIMultiKeySparseAndErrors(t *testing.T) {
	it := randMultiItem(rand.New(rand.NewPCG(5, 6)))
	for _, drop := range []string{"h1", "h2", "a", "b", "c"} {
		sp := types.Item{}
		for n, v := range it {
			if n != drop {
				sp[n] = v
			}
		}
		if _, ok, err := GSIMultiKey(tablePrefix, 9, multiHash, multiRange, ksB, sp); ok || err != nil {
			t.Fatalf("sparse without %s: ok=%v err=%v", drop, ok, err)
		}
	}
	bad := types.Item{}
	for n, v := range it {
		bad[n] = v
	}
	bad["h2"] = types.S("1")
	if _, _, err := GSIMultiKey(tablePrefix, 9, multiHash, multiRange, ksB, bad); err == nil {
		t.Fatal("mistyped HASH attribute accepted")
	}
	k, _, err := GSIMultiKey(tablePrefix, 9, multiHash, multiRange, ksB, it)
	if err != nil {
		t.Fatal(err)
	}
	k2 := slices.Clone(k)
	k2[len(GSISpace(tablePrefix, 9))] ^= 1 // corrupt the hash
	if _, err := DecodeGSIMultiKey(tablePrefix, 9, multiHash, multiRange, ksB, k2); err == nil {
		t.Fatal("hash mismatch not detected")
	}
	if _, err := GSIMultiPrefix(tablePrefix, 9, nil, nil); err == nil {
		t.Fatal("empty HASH values accepted")
	}
}
