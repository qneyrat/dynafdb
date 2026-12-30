// Package expr: placeholder environment (ExpressionAttributeNames and
// ExpressionAttributeValues) and usage tracking across the expressions of a request.

package expr

import (
	"sort"
	"strings"

	"github.com/qneyrat/dynafdb/internal/javamap"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Env holds the placeholders of one request. Use one Env for every expression of the
// request (for instance KeyConditionExpression, FilterExpression and
// ProjectionExpression of a Query) so that Used covers all of them.
type Env struct {
	// Names is ExpressionAttributeNames: "#n" -> attribute name. nil when the request
	// has none; an empty non-nil map is rejected by Validate.
	Names map[string]string
	// Values is ExpressionAttributeValues: ":v" -> value, already decoded and validated.
	Values map[string]types.AV
	// NameKeys and ValueKeys optionally list the map keys in request (JSON) order.
	// DynamoDB lists keys in Java HashMap order, which depends on insertion order when
	// two keys share a bucket; with these set, messages match it exactly. When nil, keys
	// are taken in sorted order before applying the HashMap order.
	NameKeys  []string
	ValueKeys []string
	// ReportSize gives the size of a ConditionExpression or FilterExpression over the
	// limit in its error: the service does so in Scan, TransactWriteItems and UpdateItem
	// (Alternator suite, test_limits.py, which DynamoDB Local passes; the ExtendDB suite
	// measured no size there, tests/test_update_expression_rules.py), not in Query and PutItem.
	ReportSize bool
	// Used records the placeholders the parsed expressions referenced.
	Used Usage
}

// Usage is the set of placeholders referenced by the expressions parsed so far.
type Usage struct {
	Names  map[string]bool
	Values map[string]bool
}

func (u *Usage) useName(k string) {
	if u.Names == nil {
		u.Names = map[string]bool{}
	}
	u.Names[k] = true
}

func (u *Usage) useValue(k string) {
	if u.Values == nil {
		u.Values = map[string]bool{}
	}
	u.Values[k] = true
}

// UnusedNames returns the ExpressionAttributeNames keys never referenced, in the order
// DynamoDB lists them.
func (e *Env) UnusedNames() []string {
	var out []string
	for _, k := range javaOrder(e.nameKeys()) {
		if !e.Used.Names[k] {
			out = append(out, k)
		}
	}
	return out
}

// UnusedValues returns the ExpressionAttributeValues keys never referenced, in the
// order DynamoDB lists them.
func (e *Env) UnusedValues() []string {
	var out []string
	for _, k := range javaOrder(e.valueKeys()) {
		if !e.Used.Values[k] {
			out = append(out, k)
		}
	}
	return out
}

// CheckUnused returns DynamoDB's error for placeholders that no expression used
// (names are checked before values), or nil. Call it after every expression of the
// request parsed successfully.
func (e *Env) CheckUnused() error {
	if u := e.UnusedNames(); len(u) > 0 {
		return errorf("Value provided in ExpressionAttributeNames unused in expressions: keys: {%s}", strings.Join(u, ", "))
	}
	if u := e.UnusedValues(); len(u) > 0 {
		return errorf("Value provided in ExpressionAttributeValues unused in expressions: keys: {%s}", strings.Join(u, ", "))
	}
	return nil
}

// Validate checks the placeholder maps themselves (before any expression is
// parsed): ValidateNames, then ValidateValueKeys. Attribute values must be
// validated by the caller.
func (e *Env) Validate() error {
	if err := e.ValidateNames(); err != nil {
		return err
	}
	return e.ValidateValueKeys()
}

// ValidateNames checks ExpressionAttributeNames when present: not empty, no
// key over MaxPlaceholderKey bytes, the names (ValidateNameValues), then keys
// of the form #[A-Za-z0-9_]+: the service reports the names before the form
// of the keys. Its older checks (protocol.OlderChecks) report every fault of
// the keys first: ValidateNameKeys, then
// ValidateNameValuesOlder.
func (e *Env) ValidateNames() error {
	if err := e.checkNameMap(); err != nil {
		return err
	}
	if err := e.ValidateNameValues(); err != nil {
		return err
	}
	return e.checkNameSyntax()
}

// ValidateNameKeys is ValidateNames without the names themselves.
func (e *Env) ValidateNameKeys() error {
	if err := e.checkNameMap(); err != nil {
		return err
	}
	return e.checkNameSyntax()
}

func (e *Env) checkNameMap() error {
	if e.Names != nil && len(e.Names) == 0 {
		return errorf("ExpressionAttributeNames must not be empty")
	}
	return checkKeyLengths("ExpressionAttributeNames", e.nameKeys())
}

// ValidateNameValues refuses a name that is empty or longer than
// types.MaxAttributeName.
func (e *Env) ValidateNameValues() error { return e.checkNameValues(javaOrder(e.nameKeys())) }

// ValidateNameValuesOlder is ValidateNameValues in the order of the older
// checks (package javamap), which decides which empty name is reported.
func (e *Env) ValidateNameValuesOlder() error {
	return e.checkNameValues(javamap.Order(e.nameKeys()))
}

func (e *Env) checkNameValues(keys []string) error {
	for _, k := range keys {
		if e.Names[k] == "" {
			return errorf("ExpressionAttributeNames contains invalid value: Empty attribute name for key %s", k)
		}
		if len(e.Names[k]) > types.MaxAttributeName {
			return errorf("ExpressionAttributeNames contains invalid value: "+types.MsgNameTooLarge+" for key %s", k)
		}
	}
	return nil
}

func (e *Env) checkNameSyntax() error {
	for _, k := range javaOrder(e.nameKeys()) {
		if !validPlaceholder(k, '#') {
			return errorf("ExpressionAttributeNames contains invalid key: Syntax error; key: \"%s\"", k)
		}
	}
	return nil
}

// ValidateValueKeys checks the keys of ExpressionAttributeValues when
// present: not empty, no key over MaxPlaceholderKey bytes, then keys of the
// form :[A-Za-z0-9_]+. The service reports an invalid value after them.
func (e *Env) ValidateValueKeys() error {
	if e.Values == nil {
		return nil
	}
	if len(e.Values) == 0 {
		return errorf("ExpressionAttributeValues must not be empty")
	}
	if err := checkKeyLengths("ExpressionAttributeValues", e.valueKeys()); err != nil {
		return err
	}
	for _, k := range javaOrder(e.valueKeys()) {
		if !validPlaceholder(k, ':') {
			return errorf("ExpressionAttributeValues contains invalid key: Syntax error; key: \"%s\"", k)
		}
	}
	return nil
}

// MaxPlaceholderKey is the longest ExpressionAttributeNames or
// ExpressionAttributeValues key, in bytes (Amazon DynamoDB, measured by the
// ExtendDB suite; same on DynamoDB Local).
const MaxPlaceholderKey = 255

// checkKeyLengths refuses a key over MaxPlaceholderKey bytes, before any
// other check of the keys.
func checkKeyLengths(member string, keys []string) error {
	for _, k := range javaOrder(keys) {
		if len(k) > MaxPlaceholderKey {
			return errorf("%s contains invalid key: The expression attribute map contains a key that is too long; size of key: %d", member, len(k))
		}
	}
	return nil
}

func validPlaceholder(k string, prefix byte) bool {
	if len(k) < 2 || k[0] != prefix {
		return false
	}
	for i := 1; i < len(k); i++ {
		if !isWord(k[i]) {
			return false
		}
	}
	return true
}

func (e *Env) nameKeys() []string {
	if e.NameKeys != nil {
		return e.NameKeys
	}
	return sortedKeys(e.Names)
}

func (e *Env) valueKeys() []string {
	if e.ValueKeys != nil {
		return e.ValueKeys
	}
	return sortedKeys(e.Values)
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// javaStringHash is java.lang.String.hashCode (over UTF-16 code units).
func javaStringHash(s string) int32 {
	var h int32
	for _, r := range s {
		if r >= 0x10000 {
			r -= 0x10000
			h = 31*h + int32(0xD800+(r>>10))
			h = 31*h + int32(0xDC00+(r&0x3FF))
			continue
		}
		h = 31*h + int32(r)
	}
	return h
}

// javaSpread is java.util.HashMap.hash applied to a hashCode.
func javaSpread(h int32) uint32 {
	u := uint32(h)
	return u ^ (u >> 16)
}

// javaCapacity is the table size of a java.util.HashMap after n insertions.
func javaCapacity(n int) uint32 {
	c := uint32(16)
	for float64(n) > 0.75*float64(c) {
		c *= 2
	}
	return c
}

// javaOrder returns keys (given in insertion order) in java.util.HashMap iteration
// order: by bucket, then by insertion order inside a bucket. Treeified buckets (8+
// colliding keys) are not modeled.
func javaOrder(keys []string) []string {
	mask := javaCapacity(len(keys)) - 1
	out := append([]string(nil), keys...)
	sort.SliceStable(out, func(i, j int) bool {
		return javaSpread(javaStringHash(out[i]))&mask < javaSpread(javaStringHash(out[j]))&mask
	})
	return out
}

// Size limits measured on Amazon DynamoDB by the ExtendDB suite
// (tests/test_expression_size_limit.py); DynamoDB Local applies them to
// Query, Scan, PutItem, UpdateItem, DeleteItem and TransactWriteItems with
// the same messages (engine/exprsize.go for the writes).
const (
	// MaxValuesSize bounds ExpressionAttributeValues sized as an item whose
	// attribute names are the placeholders (ValuesSize).
	MaxValuesSize = 2 << 20
	// MaxResolvedSize bounds an expression with its placeholders resolved
	// (ResolvedSize).
	MaxResolvedSize = 1 << 20
)

// ValuesSize is the size of ExpressionAttributeValues as an item: each
// placeholder's length plus the size of its value.
func (e *Env) ValuesSize() int {
	n := 0
	for k, v := range e.Values {
		n += len(k) + types.ValueSize(v)
	}
	return n
}

// ResolvedSize is the size of an expression with its placeholders resolved:
// its text, plus for each occurrence of a #name the attribute name it stands
// for and for each occurrence of a :value the size of the value.
func (e *Env) ResolvedSize(text string) int {
	n := len(text)
	for i := 0; i < len(text); i++ {
		c := text[i]
		if c != '#' && c != ':' {
			continue
		}
		j := i + 1
		for j < len(text) && isWord(text[j]) {
			j++
		}
		k := text[i:j]
		if c == '#' {
			n += len(e.Names[k])
		} else if v, ok := e.Values[k]; ok {
			n += types.ValueSize(v)
		}
		i = j - 1
	}
	return n
}
