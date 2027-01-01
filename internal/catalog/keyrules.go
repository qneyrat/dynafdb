package catalog

import (
	"strings"
	"unicode/utf16"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// The rules of a key schema against AttributeDefinitions, in the service's
// order (ExtendDB suite, tests/test_key_schema_definitions.py and
// test_key_schema_repeated_attribute.py). The same function checks the
// table's, each LSI's and each GSI's.

const (
	MsgKeysOverDefinitions = "Invalid KeySchema: Some index key attribute have no definition"
	MsgSameKeyName         = "Both the Hash Key and the Range Key element in the KeySchema have the same name"
	MsgRepeatedKeyName     = "The KeySchema contains multiple key attributes with the same name"
	msgDuplicatedAttribute = "Attribute Name is duplicated: "
)

// keyRules says which schema is checked.
type keyRules struct {
	max   int  // elements at most
	index bool // an index: the faults of the shape are worded for one
	first bool // the first schema of the request: a name defined twice is looked for here
}

func definedNames(defs []api.AttributeDefinition) []string {
	out := make([]string, len(defs))
	for i, d := range defs {
		out[i] = str(d.AttributeName)
	}
	return out
}

// checkKeys returns the HASH then the RANGE attributes of ks, with their
// types.
func checkKeys(ks []api.KeySchemaElement, defs []api.AttributeDefinition, r keyRules) (hash, rng []types.KeyAttr, err error) {
	if len(ks) > r.max {
		parts := make([]string, len(ks))
		for i, e := range ks {
			parts[i] = "KeySchemaElement(attributeName=" + str(e.AttributeName) + ", keyType=" + string(*e.KeyType) + ")"
		}
		var c protocol.Constraints
		c.Value("["+strings.Join(parts, ", ")+"]", "keySchema", protocol.MaxLength(r.max))
		return nil, nil, c.Err()
	}
	if len(ks) > len(defs) {
		return nil, nil, validation(MsgKeysOverDefinitions)
	}
	names, seen := make([]string, len(ks)), map[string]bool{}
	for i, e := range ks {
		names[i] = *e.AttributeName
		if seen[names[i]] {
			if len(ks) == 2 && *ks[0].KeyType != *ks[1].KeyType {
				return nil, nil, validation(MsgSameKeyName)
			}
			return nil, nil, validation(MsgRepeatedKeyName)
		}
		seen[names[i]] = true
	}
	kinds := map[string]types.Kind{}
	for _, d := range defs {
		if _, dup := kinds[*d.AttributeName]; dup && r.first {
			return nil, nil, validation(msgDuplicatedAttribute + *d.AttributeName)
		}
		kinds[*d.AttributeName] = types.KindFromString(string(*d.AttributeType))
	}
	for _, n := range names {
		if _, ok := kinds[n]; !ok {
			return nil, nil, invalid("Some index key attributes are not defined in AttributeDefinitions. Keys: " +
				listing(sized(names)) + ", AttributeDefinitions: " + listing(sized(definedNames(defs))))
		}
	}
	for _, e := range ks {
		a := types.KeyAttr{Name: *e.AttributeName, Kind: kinds[*e.AttributeName]}
		if *e.KeyType == "RANGE" {
			rng = append(rng, a)
			continue
		}
		if len(rng) > 0 {
			if *ks[0].KeyType == "RANGE" {
				return nil, nil, r.shape("first", "HASH")
			}
			return nil, nil, validation(MsgKeyOrder) // wording not verified
		}
		hash = append(hash, a)
	}
	switch {
	case len(hash) == 0:
		return nil, nil, r.shape("first", "HASH")
	case r.max == 2 && len(hash) > 1:
		return nil, nil, r.shape("second", "RANGE")
	case len(hash) > MaxGSIHashKeys:
		return nil, nil, validation(MsgTooManyGSIHashKeys)
	case len(rng) > MaxGSIRangeKeys:
		return nil, nil, validation(MsgTooManyGSIRangeKeys)
	}
	return hash, rng, nil
}

func (r keyRules) shape(place, kind string) error {
	if r.index {
		return invalid("Index KeySchema: The " + place + " KeySchemaElement is not a " + kind + " type")
	}
	return validation("Invalid KeySchema: The " + place + " KeySchemaElement is not a " + kind + " key type")
}

func pairSchema(hash, rng []types.KeyAttr) types.KeySchema {
	ks := types.KeySchema{PartitionKey: hash[0].Name, PartitionKind: hash[0].Kind}
	if len(rng) > 0 {
		ks.SortKey, ks.SortKind = rng[0].Name, rng[0].Kind
	}
	return ks
}

// checkProjection checks a projection whose type is in the enum or missing.
func checkProjection(p *api.Projection) (Projection, error) {
	if p.ProjectionType == nil {
		return Projection{}, invalid("Unknown ProjectionType: null")
	}
	t := string(*p.ProjectionType)
	switch {
	case t == ProjectInclude && len(p.NonKeyAttributes) == 0:
		return Projection{}, invalid("ProjectionType is INCLUDE, but NonKeyAttributes is not specified")
	case t != ProjectInclude && len(p.NonKeyAttributes) > 0:
		return Projection{}, invalid("ProjectionType is " + t + ", but NonKeyAttributes is specified")
	}
	seen := map[string]bool{}
	for _, a := range p.NonKeyAttributes {
		if seen[a] {
			return Projection{}, invalid("Duplicate attribute in NonKeyAttributes: " + a) // wording not verified
		}
		seen[a] = true
	}
	return Projection{Type: t, NonKey: append([]string(nil), p.NonKeyAttributes...)}, nil
}

// The service prints sets of names in the order of a java.util.HashSet:
// by bucket, then by insertion. hashSet reproduces it, except for buckets of
// nine names and more in tables of 64 buckets and more, which Java turns into
// trees.
type hashSet struct {
	buckets [][]string
	n       int
}

func newHashSet(capacity int) *hashSet {
	n := 1
	for n < capacity {
		n *= 2
	}
	return &hashSet{buckets: make([][]string, n)}
}

// sized returns a set made for the number of names it gets.
func sized(names []string) *hashSet {
	s := newHashSet((4*len(names) + 2) / 3) // ceil(n / 0.75)
	for _, n := range names {
		s.add(n)
	}
	return s
}

func hashBucket(name string, buckets int) int {
	var h uint32
	for _, u := range utf16.Encode([]rune(name)) {
		h = 31*h + uint32(u)
	}
	return int((h ^ h>>16) & uint32(buckets-1))
}

func (s *hashSet) has(name string) bool {
	for _, n := range s.buckets[hashBucket(name, len(s.buckets))] {
		if n == name {
			return true
		}
	}
	return false
}

func (s *hashSet) add(name string) {
	if s.has(name) {
		return
	}
	b := hashBucket(name, len(s.buckets))
	s.buckets[b] = append(s.buckets[b], name)
	if len(s.buckets[b]) > 8 && len(s.buckets) < 64 {
		s.grow()
	}
	if s.n++; 4*s.n > 3*len(s.buckets) {
		s.grow()
	}
}

func (s *hashSet) grow() {
	old := s.buckets
	s.buckets = make([][]string, 2*len(old))
	for _, names := range old {
		for _, n := range names {
			b := hashBucket(n, len(s.buckets))
			s.buckets[b] = append(s.buckets[b], n)
		}
	}
}

func listing(s *hashSet) string {
	var out []string
	for _, b := range s.buckets {
		out = append(out, b...)
	}
	return "[" + strings.Join(out, ", ") + "]"
}
