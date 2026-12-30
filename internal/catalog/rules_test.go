package catalog

import (
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/api"
)

// TestListingOrder pins the order of the names in the sentences about key
// attributes, which is that of a Java HashSet: by bucket, and by insertion
// within a bucket ("Aa" and "BB" have the same hash).
func TestListingOrder(t *testing.T) {
	for _, tc := range []struct {
		names []string
		want  string
	}{
		{[]string{"pk", "sk", "a"}, "[a, sk, pk]"}, // buckets 11, 8 and 1 of 16
		{[]string{"BB", "Aa"}, "[BB, Aa]"},
		{[]string{"Aa", "BB"}, "[Aa, BB]"},
		{[]string{"pk", "pk"}, "[pk]"},
	} {
		s := newHashSet(16)
		for _, n := range tc.names {
			s.add(n)
		}
		if got := listing(s); got != tc.want {
			t.Errorf("%v: %s, want %s", tc.names, got, tc.want)
		}
	}
}

// TestTagUnicode: a tag holds letters, digits, spaces and _.:/=+-@, counted
// in UTF-16 units; letters added after Unicode 13 are not known to the
// service.
func TestTagUnicode(t *testing.T) {
	for _, tc := range []struct {
		key, value string
		ok         bool
	}{
		{"team", "a b", true},
		{"_.:/=+-@", "", true},
		{"été", "日本", true},
		{"k!", "", false},
		{"k", "v#", false},
		{"", "v", false},
		{strings.Repeat("k", 128), strings.Repeat("v", 256), true},
		{strings.Repeat("k", 129), "", false},
		{"k", strings.Repeat("v", 257), false},
		{strings.Repeat("\U00020000", 64), "", true},
		{strings.Repeat("\U00020000", 65), "", false},
		{"\u0870", "", false}, // Arabic letter of Unicode 14
	} {
		err := checkTags([]api.Tag{{Key: &tc.key, Value: &tc.value}})
		if (err == nil) != tc.ok {
			t.Errorf("%.20q=%.20q: %v", tc.key, tc.value, err)
		}
	}
	for _, key := range []string{"aws:x", "AWS:x", "aw\u017f:x"} {
		if checkReservedTags([]api.Tag{{Key: &key, Value: api.Ptr("")}}) == nil {
			t.Errorf("%q accepted", key)
		}
	}
}
