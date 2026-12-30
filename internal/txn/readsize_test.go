package txn

import (
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/types"
)

func TestReadSize(t *testing.T) {
	str := func(n int) types.AV { return types.AV{Kind: types.KindS, S: strings.Repeat("s", n)} }
	null := types.AV{Kind: types.KindNULL}
	nulls := func(n int) []types.AV {
		l := make([]types.AV, n)
		for i := range l {
			l[i] = null
		}
		return l
	}
	for _, tc := range []struct {
		name string
		v    types.AV
		want int // of an attribute "a": 3 for its name
	}{
		{"null", null, 3},
		{"bool", types.AV{Kind: types.KindBOOL, BOOL: true}, 4},
		{"empty string", str(0), 4},
		{"string of 127", str(127), 3 + 128},
		{"string of 128", str(128), 3 + 130},
		{"number", types.AV{Kind: types.KindN, N: "-12345"}, 3 + 1 + 5},
		{"binary", types.AV{Kind: types.KindB, B: make([]byte, 16384)}, 3 + 3 + 16384},
		{"string set", types.AV{Kind: types.KindSS, SS: []string{"x", "yy"}}, 3 + 1 + 2 + 3},
		{"number set", types.AV{Kind: types.KindNS, NS: []string{"1", "100"}}, 3 + 1 + 3 + 3},
		{"empty list", types.AV{Kind: types.KindL}, 3 + 1 + 2},
		{"list", types.AV{Kind: types.KindL, L: []types.AV{null, str(1)}}, 3 + 1 + 2 + 1 + 3},
		// 3 + 124 bytes of item size, then 128: its varint grows.
		{"list of size 127", types.AV{Kind: types.KindL, L: nulls(62)}, 3 + 1 + 2 + 62},
		{"list of size 129", types.AV{Kind: types.KindL, L: nulls(63)}, 3 + 1 + 3 + 63},
		{"map", types.AV{Kind: types.KindM, M: map[string]types.AV{"kk": null}}, 3 + 1 + 2 + 4},
	} {
		if got := readSize(types.Item{"a": tc.v}) - 8; got != tc.want {
			t.Errorf("%s: %d, want %d", tc.name, got, tc.want)
		}
	}
	if readSize(nil) != 4 || readSize(types.Item{}) != 4 {
		t.Error("an empty item counts 4 bytes")
	}
}
