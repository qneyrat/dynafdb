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

// TestCapacityBounds: the member's minimum, the largest capacity the service
// reads, then the quota of a table (ExtendDB suite,
// tests/test_capacity_figure_bounds.py).
func TestCapacityBounds(t *testing.T) {
	const most = 1_000_000_000_000
	for _, tc := range []struct {
		read, write int64
		want        string
	}{
		{40000, 40000, ""},
		{most + 1, 0, "1 validation error detected: Value '0' at 'provisionedThroughput.writeCapacityUnits' failed to satisfy constraint: Member must have value greater than or equal to 1"},
		{most + 1, most + 1, "Given value 1000000000001 for ReadCapacityUnits is out of bounds"},
		{40001, most + 1, "Given value 1000000000001 for WriteCapacityUnits is out of bounds"},
		{5, most, "The requested WriteCapacityUnits, 1000000000000, is above the per table maximum for the account in eu-west-3. Per table maximum: 40000. Refer to the Amazon DynamoDB Developer Guide for current limits and how to request higher limits."},
	} {
		pt := &api.ProvisionedThroughput{ReadCapacityUnits: &tc.read, WriteCapacityUnits: &tc.write}
		_, err := validateCreate(&api.CreateTableInput{TableName: api.Ptr("tab"), ProvisionedThroughput: pt,
			AttributeDefinitions: []api.AttributeDefinition{{AttributeName: api.Ptr("pk"), AttributeType: api.Ptr(api.ScalarAttributeType("S"))}},
			KeySchema:            []api.KeySchemaElement{{AttributeName: api.Ptr("pk"), KeyType: api.Ptr(api.KeyType("HASH"))}}}, "eu-west-3")
		up := checkUpdate(&api.UpdateTableInput{TableName: api.Ptr("tab"), ProvisionedThroughput: pt}, "eu-west-3")
		for op, err := range map[string]error{"CreateTable": err, "UpdateTable": up} {
			got := ""
			if err != nil {
				_, got, _ = strings.Cut(err.Error(), ": ")
			}
			if got != tc.want {
				t.Errorf("%s %d %d: %q, want %q", op, tc.read, tc.write, got, tc.want)
			}
		}
	}
}
