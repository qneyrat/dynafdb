// Package types holds the DynamoDB data model shared by every other package:
// attribute values, items and key schemas.
//
// Numbers (N, NS) are always stored in canonical form as produced by
// number.Canonical, so two equal numbers have equal strings.
package types

// Kind is the DynamoDB type of an attribute value.
type Kind uint8

const (
	KindInvalid Kind = iota
	KindS
	KindN
	KindB
	KindSS
	KindNS
	KindBS
	KindBOOL
	KindNULL
	KindL
	KindM
)

// KindRefused is the kind of a PartiQL parameter that was read and refused
// for its content: S is the message. The statement fails when it is reached
// (package partiql/exec), not the whole request; no such value goes further.
const KindRefused Kind = 255

// Refused is a parameter refused with a message.
func Refused(message string) AV { return AV{Kind: KindRefused, S: message} }

// String returns the DynamoDB type descriptor ("S", "N", "SS", "BOOL", ...).
func (k Kind) String() string {
	switch k {
	case KindS:
		return "S"
	case KindN:
		return "N"
	case KindB:
		return "B"
	case KindSS:
		return "SS"
	case KindNS:
		return "NS"
	case KindBS:
		return "BS"
	case KindBOOL:
		return "BOOL"
	case KindNULL:
		return "NULL"
	case KindL:
		return "L"
	case KindM:
		return "M"
	}
	return "INVALID"
}

// KindFromString parses a DynamoDB type descriptor. It returns KindInvalid for unknown input.
func KindFromString(s string) Kind {
	for k := KindS; k <= KindM; k++ {
		if k.String() == s {
			return k
		}
	}
	return KindInvalid
}

// AV is one DynamoDB attribute value. Only the field matching Kind is meaningful.
// N and NS hold canonical decimal strings (see package number).
type AV struct {
	Kind Kind
	// textOrder is set by TextOrder: how an NS is listed when encoded.
	textOrder bool
	S         string
	N         string
	B         []byte
	SS        []string
	NS        []string
	BS        [][]byte
	BOOL      bool
	L         []AV
	M         map[string]AV
}

// Item is a DynamoDB item: attribute name to value.
type Item map[string]AV

// Constructors.
func S(s string) AV         { return AV{Kind: KindS, S: s} }
func N(canonical string) AV { return AV{Kind: KindN, N: canonical} }
func B(b []byte) AV         { return AV{Kind: KindB, B: b} }
func SS(v ...string) AV     { return AV{Kind: KindSS, SS: v} }
func NS(canon ...string) AV { return AV{Kind: KindNS, NS: canon} }
func BS(v ...[]byte) AV     { return AV{Kind: KindBS, BS: v} }
func Bool(v bool) AV        { return AV{Kind: KindBOOL, BOOL: v} }
func Null() AV              { return AV{Kind: KindNULL, BOOL: true} }
func L(v ...AV) AV          { return AV{Kind: KindL, L: v} }
func M(m map[string]AV) AV  { return AV{Kind: KindM, M: m} }

// KeyType is HASH or RANGE.
type KeyType string

const (
	KeyHash  KeyType = "HASH"
	KeyRange KeyType = "RANGE"
)

// KeyElement is one element of a key schema.
type KeyElement struct {
	Name string
	Type KeyType
}

// KeySchema is the primary key of a table or index: a partition key and an optional sort key.
// ScalarKinds holds the declared type (S, N or B) of each key attribute.
type KeySchema struct {
	PartitionKey  string
	PartitionKind Kind
	SortKey       string // empty when the table has no sort key
	SortKind      Kind
}

// HasSortKey reports whether the schema has a sort key.
func (k KeySchema) HasSortKey() bool { return k.SortKey != "" }

// KeyAttr is one key attribute and its declared type (S, N or B). A global
// secondary index with multi-attribute keys lists its HASH and its RANGE
// attributes as KeyAttrs, in key schema order.
type KeyAttr struct {
	Name string `json:"name"`
	Kind Kind   `json:"kind"`
}
