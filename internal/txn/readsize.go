package txn

import (
	"math/bits"

	"github.com/qneyrat/dynafdb/internal/types"
)

// The size of the items a transaction reads, which the service bounds by
// MaxPayload. It is not the item size: every length is counted too, as a
// varint (measured by the ExtendDB suite,
// tests/test_transact_get_payload_size.py; DynamoDB Local counts 4 bytes per
// Get and the item sizes).

// emptyReadSize is what a key without an item counts, and an item without an
// attribute.
const emptyReadSize = 4

// readSize is what a returned item counts.
func readSize(it types.Item) int {
	if len(it) == 0 {
		return emptyReadSize
	}
	n := 8
	for name, v := range it {
		n += entryReadSize(name, v)
	}
	return n
}

func entryReadSize(name string, v types.AV) int {
	return 1 + sized(len(name)) + valueReadSize(v)
}

func valueReadSize(v types.AV) int {
	switch v.Kind {
	case types.KindNULL:
		return 0
	case types.KindSS, types.KindNS, types.KindBS:
		n := varintLen(len(v.SS) + len(v.NS) + len(v.BS))
		for _, s := range v.SS {
			n += sized(len(s))
		}
		for _, s := range v.NS {
			n += sized(types.NumberSize(s))
		}
		for _, b := range v.BS {
			n += sized(len(b))
		}
		return n
	case types.KindL, types.KindM:
		n := varintLen(len(v.L)+len(v.M)) + varintLen(types.ValueSize(v))
		for _, e := range v.L {
			n += 1 + valueReadSize(e)
		}
		for k, e := range v.M {
			n += entryReadSize(k, e)
		}
		return sized(n)
	case types.KindBOOL:
		return 1
	}
	return sized(types.ValueSize(v))
}

// sized is n bytes after the varint of n.
func sized(n int) int { return varintLen(n) + n }

// varintLen is the length of n written seven bits a byte.
func varintLen(n int) int { return (bits.Len(uint(n)|1) + 6) / 7 }
