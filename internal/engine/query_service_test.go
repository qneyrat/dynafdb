package engine_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Answers of Query and Scan that Amazon DynamoDB and DynamoDB Local word or
// order differently: ours are Amazon DynamoDB's, as the ExtendDB suite
// measured them (decision D13). The recordings of DynamoDB Local stay in
// testdata, with our answers beside them in testdata/service.

// svcTable has a composite key, an LSI, a GSI with a sort key, a KEYS_ONLY
// GSI with only a HASH attribute, and a GSI with two HASH and two RANGE
// attributes.
const svcTable = `{"TableName":"svc","BillingMode":"PAY_PER_REQUEST",
"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"},
{"AttributeName":"ls","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"},{"AttributeName":"gs","AttributeType":"S"},
{"AttributeName":"h1","AttributeType":"S"},{"AttributeName":"h2","AttributeType":"S"},{"AttributeName":"r1","AttributeType":"S"},{"AttributeName":"r2","AttributeType":"N"}],
"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],
"LocalSecondaryIndexes":[{"IndexName":"lsi","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"ls","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}],
"GlobalSecondaryIndexes":[
{"IndexName":"gsi","KeySchema":[{"AttributeName":"g","KeyType":"HASH"},{"AttributeName":"gs","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}},
{"IndexName":"gko","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"KEYS_ONLY"}},
{"IndexName":"multi","KeySchema":[{"AttributeName":"h1","KeyType":"HASH"},{"AttributeName":"h2","KeyType":"HASH"},{"AttributeName":"r1","KeyType":"RANGE"},{"AttributeName":"r2","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}]}`

const svcHashTable = `{"TableName":"svch","BillingMode":"PAY_PER_REQUEST",
"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}]}`

// svcRead runs one Query or Scan; members are JSON members added to
// "TableName":"svc" (a member written again wins).
func svcRead(t *testing.T, e *engine.Engine, op, members string) (any, string) {
	t.Helper()
	req := map[string]json.RawMessage{"TableName": json.RawMessage(`"svc"`)}
	if err := json.Unmarshal([]byte("{"+members+"}"), &req); err != nil {
		t.Fatalf("%s: %v", members, err)
	}
	body, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	out, err := callConf(context.Background(), e, op, body)
	if err == nil {
		return out, ""
	}
	pe, ok := protocol.AsError(err)
	if !ok {
		t.Fatalf("%s: %v", members, err)
	}
	if pe.Name() != "ValidationException" {
		return nil, pe.Name()
	}
	return nil, pe.Message
}

func newServiceEngine(t *testing.T) *engine.Engine {
	t.Helper()
	e, cat := newEngine(t)
	for _, src := range []string{svcTable, svcHashTable} {
		var in api.CreateTableInput
		if err := protocol.Unmarshal([]byte(src), &in); err != nil {
			t.Fatal(err)
		}
		if _, err := cat.CreateTable(context.Background(), &in); err != nil {
			t.Fatal(err)
		}
	}
	return e
}

// kce is the members of a key condition; vals alternates placeholders and
// S values ("N:" and "B:" prefix the other types).
func kce(expression string, vals ...string) string {
	var v []string
	for i := 0; i+1 < len(vals); i += 2 {
		kind, s := "S", vals[i+1]
		if len(s) > 1 && s[1] == ':' {
			kind, s = s[:1], s[2:]
		}
		v = append(v, fmt.Sprintf("%q:{%q:%q}", vals[i], kind, s))
	}
	return fmt.Sprintf(`"KeyConditionExpression":%q,"ExpressionAttributeValues":{%s}`, expression, strings.Join(v, ","))
}

const (
	svcCondition = "Invalid KeyConditionExpression: "
	svcOnePerKey = svcCondition + "KeyConditionExpressions must only contain one condition per key"
	svcNested    = svcCondition + "KeyConditionExpressions cannot have conditions on nested attributes"
	svcOperator  = svcCondition + "Invalid operator used in KeyConditionExpression: "
	svcFirst     = "Invalid condition in KeyConditionExpression: begins_with operator must have the key attribute as its first operand"
	svcType      = "One or more parameter values were invalid: Condition parameter type does not match schema type"
	svcScalar    = "Key attributes must be scalars; list random access '[]' and map lookup '.' are not allowed: Key: "
	svcConsist   = "Consistent reads are not supported on global secondary indexes"
	svcAllOnGko  = "One or more parameter values were invalid: Select type ALL_ATTRIBUTES is not supported for global secondary index gko because its projection type is not ALL"
	svcEmptyKey  = "One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: "
)

func svcCount(n, k int) string {
	return fmt.Sprintf("The number of query conditions (%d) exceeds the number of key attributes defined in the schema (%d)", n, k)
}

func svcMissed(name string) string { return "Query condition missed key schema element: " + name }

func TestServiceKeyCondition(t *testing.T) {
	e := newServiceEngine(t)
	missing := `,"TableName":"nothere"`
	gsi := `,"IndexName":"gsi"`
	multi := `,"IndexName":"multi"`
	legacy := func(conds ...string) string { return `"KeyConditions":{` + strings.Join(conds, ",") + `}` }
	cond := func(name, op string, vals ...string) string {
		return fmt.Sprintf(`%q:{"ComparisonOperator":%q,"AttributeValueList":[%s]}`, name, op, strings.Join(vals, ","))
	}
	for _, c := range []struct{ name, members, want string }{
		// The expression alone: before the table, the index, Select and the
		// unused placeholders.
		{"duplicate, no table", kce("pk = :a AND pk = :b", ":a", "a", ":b", "b") + missing, svcOnePerKey},
		{"duplicate, unused value", kce("pk = :a AND pk = :b", ":a", "a", ":b", "b", ":z", "z"), svcOnePerKey},
		{"duplicate, bad Select", kce("pk = :a AND pk = :b", ":a", "a", ":b", "b") + `,"Select":"BOGUS"`, svcOnePerKey},
		{"duplicate before the operator", kce("pk = :a AND pk <> :b", ":a", "a", ":b", "b"), svcOnePerKey},
		{"begins_with first operand before the operator", kce("pk <> :a AND begins_with(:b, sk)", ":a", "a", ":b", "b") + missing, svcFirst},
		{"nested path, any attribute", kce("foo.bar = :a", ":a", "a") + missing, svcNested},
		{"operator, bad Select", kce("pk = :a AND contains(sk, :b)", ":a", "a", ":b", "b") + `,"Select":"BOGUS"`, svcOperator + "contains"},
		{"NOT hides a function", kce("pk = :a AND NOT size(sk) = :b", ":a", "a", ":b", "N:1"), svcOperator + "NOT"},
		{"key condition before the projection", kce("pk = :a AND pk = :b", ":a", "a", ":b", "b") + `,"ProjectionExpression":"a,,"`, svcOnePerKey},
		{"no such table", kce("pk > :a", ":a", "a") + missing, "ResourceNotFoundException"},

		// The key schema.
		{"three", kce("pk = :a AND sk = :b AND z = :c", ":a", "a", ":b", "b", ":c", "c"), svcCount(3, 2)},
		{"two on a hash-only table", kce("pk = :a AND z = :c", ":a", "a", ":c", "c") + `,"TableName":"svch"`, svcCount(2, 1)},
		{"no HASH", kce("sk = :b", ":b", "b"), svcMissed("pk")},
		{"HASH type before its operator", kce("pk > :a", ":a", "N:1"), svcType},
		{"HASH operator", kce("pk > :a AND sk = :b", ":a", "a", ":b", "N:1"), "Query key condition not supported"},
		{"not the RANGE", kce("pk = :a AND z = :c", ":a", "a", ":c", "N:1"), svcMissed("sk")},
		{"RANGE type", kce("pk = :a AND sk = :c", ":a", "a", ":c", "N:1"), svcType},
		{"ConsistentRead before the schema", kce("sk = :b", ":b", "b") + gsi + `,"ConsistentRead":true`, svcConsist},
		{"index, no HASH", kce("pk = :b", ":b", "b") + gsi, svcMissed("g")},
		{"multi, one HASH", kce("h1 > :a", ":a", "a") + multi, "HASH key attributes h1, h2 must have equality conditions specified in the query"},
		{"multi, other attribute", kce("h1 = :a AND h2 = :b AND r1 = :c AND z = :d", ":a", "a", ":b", "b", ":c", "c", ":d", "d") + multi, svcMissed("r2")},
		{"multi, count", kce("h1 = :a AND h2 = :b AND r1 = :c AND r2 = :d AND z = :e", ":a", "a", ":b", "b", ":c", "c", ":d", "N:1", ":e", "e") + multi, svcCount(5, 4)},

		// KeyConditions.
		{"legacy operator, no table", legacy(cond("pk", "EQ", `{"N":"1"}`), cond("sk", "NE", `{"S":"a"}`)) + missing, engine.MsgNotIndexable},
		{"legacy value before the operator", legacy(cond("pk", "NE", `{"S":"a"}`), cond("sk", "LT", `{"BOOL":true}`)), "One or more parameter values were invalid: ComparisonOperator LT is not valid for BOOL AttributeValue type"},
		{"legacy unknown operator", legacy(cond("pk", "eq", `{"S":"a"}`)), "1 validation error detected: Value 'eq' at 'keyConditions.pk.member.comparisonOperator' failed to satisfy constraint: Member must satisfy enum value set: [IN, NULL, BETWEEN, LT, NOT_CONTAINS, EQ, GT, NOT_NULL, NE, LE, BEGINS_WITH, GE, CONTAINS]"},
		{"legacy other attribute", legacy(cond("pk", "EQ", `{"S":"a"}`), cond("z", "EQ", `{"S":"a"}`)), svcMissed("sk")},

		// Nested paths: after the key condition, before the key values and
		// the start key; projection first.
		{"projection path after the key condition", kce("sk = :b", ":b", "b") + `,"ProjectionExpression":"pk.x"`, svcMissed("pk")},
		{"projection path before an empty key", kce("pk = :a", ":a", "") + `,"ProjectionExpression":"sk.x, pk.x","ExclusiveStartKey":{"z":{"S":"a"}}`, svcScalar + "sk"},
		{"projection path before the filter's", kce("g = :a", ":a", "a") + gsi + `,"ProjectionExpression":"gs.x","FilterExpression":"pk.x = :a"`, svcScalar + "gs"},
		{"filter path into a key not read by", kce("g = :a", ":a", "a") + gsi + `,"FilterExpression":"pk.x = :a"`, svcScalar + "pk"},
		{"filter path into a key read by", kce("pk = :a", ":a", "a") + `,"FilterExpression":"sk.x = :a"`, "Filter Expression can only contain non-primary key attributes: Primary key attribute: sk"},

		// Key values.
		{"empty on an index", kce("g = :a AND gs = :b", ":a", "a", ":b", "") + gsi, svcEmptyKey + "gs"},
		{"empty before a filter on a key", kce("pk = :a", ":a", "") + `,"FilterExpression":"pk = :a"`, svcEmptyKey + "pk"},
		{"HASH of 2048 bytes", kce("pk = :a", ":a", strings.Repeat("x", 2048)), ""},
		{"HASH of 2049 bytes, before the start key", kce("pk = :a", ":a", strings.Repeat("x", 2049)) + `,"ExclusiveStartKey":{"z":{"S":"a"}}`, engine.MsgHashKeyTooLarge},
		{"HASH of 2049 bytes, before Select", kce("g = :a", ":a", strings.Repeat("x", 2049)) + `,"IndexName":"gko","Select":"ALL_ATTRIBUTES"`, engine.MsgHashKeyTooLarge},
		{"HASH values of 2049 bytes together", kce("h1 = :a AND h2 = :b AND r1 = :c", ":a", strings.Repeat("x", 2048), ":b", "y", ":c", strings.Repeat("z", 1025)) + multi, engine.MsgHashKeysTooLarge},
		{"HASH values of 2048 bytes together", kce("h1 = :a AND h2 = :b", ":a", strings.Repeat("x", 2047), ":b", "y") + multi, ""},

		{"filter on a key before the start key", kce("pk = :a", ":a", "a") + `,"FilterExpression":"sk = :a","ExclusiveStartKey":{"z":{"S":"a"}}`, "Filter Expression can only contain non-primary key attributes: Primary key attribute: sk"},
		{"start key before Select", kce("g = :a", ":a", "a") + `,"IndexName":"gko","Select":"ALL_ATTRIBUTES","ExclusiveStartKey":{"z":{"S":"a"}}`, engine.MsgStartKeyInvalid},
		{"Select", kce("g = :a", ":a", "a") + `,"IndexName":"gko","Select":"ALL_ATTRIBUTES"`, svcAllOnGko},
		{"empty AttributesToGet", legacy(cond("pk", "EQ", `{"S":"a"}`)) + `,"AttributesToGet":[]`, "1 validation error detected: Value at 'AttributesToGet' failed to satisfy constraint: Member must have length greater than or equal to 1"},
	} {
		if _, got := svcRead(t, e, "Query", c.members); got != c.want {
			t.Errorf("%s:\n got %q\nwant %q", c.name, got, c.want)
		}
	}
}

func TestServiceQueryStartKey(t *testing.T) {
	e := newServiceEngine(t)
	for _, sk := range []string{"a", "ab", "abz", "m", "z"} {
		item := fmt.Sprintf(`{"TableName":"svc","Item":{"pk":{"S":"p"},"sk":{"S":%q},"ls":{"S":%q},"g":{"S":"p"},"gs":{"S":%q}}}`, sk, sk, sk)
		if _, err := callConf(context.Background(), e, "PutItem", []byte(item)); err != nil {
			t.Fatal(err)
		}
	}
	const (
		served    = ""
		predicate = engine.MsgStartKeyPredicate
		exclusive = engine.MsgStartKeyExclusive
		partition = engine.MsgStartKeyPartition
		restart   = engine.MsgStartKeyRestart
	)
	// The condition is on "S", the sort key of what is read, against :v (and
	// :w); the start key is on partition p or q at the sort value at.
	for _, c := range []struct {
		cond, v, w string
		forward    bool
		p, at      string
		table, ix  string
	}{
		{"", "", "", true, "p", "ab", served, served},
		{"", "", "", true, "q", "ab", partition, partition},
		{"", "", "", false, "q", "ab", partition, partition},
		{"S >= :v", "m", "", true, "p", "m", served, served},
		{"S >= :v", "m", "", false, "p", "m", predicate, served},
		{"S >= :v", "m", "", true, "p", "a", predicate, predicate},
		{"S >= :v", "a", "", true, "q", "m", restart, restart},
		{"S >= :v", "m", "", true, "q", "a", predicate, predicate},
		{"S <= :v", "m", "", true, "p", "m", predicate, served},
		{"S <= :v", "m", "", true, "q", "m", predicate, restart},
		{"S > :v", "m", "", true, "p", "m", predicate, predicate},
		{"S < :v", "m", "", true, "p", "m", predicate, predicate},
		{"S BETWEEN :v AND :w", "a", "m", true, "p", "m", predicate, served},
		{"S BETWEEN :v AND :w", "a", "m", false, "p", "a", predicate, served},
		{"S BETWEEN :v AND :w", "a", "m", false, "p", "m", served, served},
		{"S = :v", "m", "", true, "p", "m", exclusive, served},
		{"S = :v", "m", "", false, "p", "m", exclusive, served},
		{"S = :v", "m", "", true, "p", "a", predicate, predicate},
		{"S = :v", "m", "", true, "q", "m", restart, restart},
		{"begins_with(S, :v)", "ab", "", true, "p", "ab", served, served},
		{"begins_with(S, :v)", "ab", "", false, "p", "ab", partition, served},
		{"begins_with(S, :v)", "ab", "", false, "p", "abz", served, served},
		{"begins_with(S, :v)", "ab", "", false, "p", "m", predicate, predicate},
	} {
		for _, r := range []struct{ index, hash, sort, want string }{{"", "pk", "sk", c.table}, {"lsi", "pk", "ls", c.ix}, {"gsi", "g", "gs", c.ix}} {
			vals := []string{":p", "p"}
			expression := r.hash + " = :p"
			if c.cond != "" {
				expression += " AND " + strings.ReplaceAll(c.cond, "S", r.sort)
				vals = append(vals, ":v", c.v)
				if c.w != "" {
					vals = append(vals, ":w", c.w)
				}
			}
			key := map[string]string{"pk": "p", "sk": c.at}
			key[r.hash], key[r.sort] = c.p, c.at
			var esk []string
			for n, v := range key {
				esk = append(esk, fmt.Sprintf(`%q:{"S":%q}`, n, v))
			}
			members := kce(expression, vals...) + fmt.Sprintf(`,"ScanIndexForward":%v,"ExclusiveStartKey":{%s}`, c.forward, strings.Join(esk, ","))
			if r.index != "" {
				members += fmt.Sprintf(`,"IndexName":%q`, r.index)
			}
			if _, got := svcRead(t, e, "Query", members); got != r.want {
				t.Errorf("%s :v=%q :w=%q forward %v, start %s/%s, index %q:\n got %q\nwant %q", expression, c.v, c.w, c.forward, c.p, c.at, r.index, got, r.want)
			}
		}
	}

	// Every page's key is accepted back: a page that ends where the
	// condition does has none.
	for _, c := range []struct {
		cond, v string
		forward bool
		count   int
	}{
		{"begins_with(sk, :v)", "ab", false, 2}, {"begins_with(sk, :v)", "ab", true, 2},
		{"sk >= :v", "m", false, 2}, {"sk <= :v", "m", true, 4}, {"sk = :v", "m", true, 1},
	} {
		members, count := kce("pk = :p AND "+c.cond, ":p", "p", ":v", c.v)+fmt.Sprintf(`,"Limit":1,"ScanIndexForward":%v`, c.forward), 0
		for next := ""; ; {
			out, msg := svcRead(t, e, "Query", members+next)
			if msg != "" {
				t.Fatalf("%s forward %v, page %s: %s", c.cond, c.forward, next, msg)
			}
			o := out.(*api.QueryOutput)
			count += int(o.Count)
			if o.LastEvaluatedKey == nil {
				break
			}
			next = fmt.Sprintf(`,"ExclusiveStartKey":{"pk":{"S":%q},"sk":{"S":%q}}`, o.LastEvaluatedKey["pk"].S, o.LastEvaluatedKey["sk"].S)
		}
		if count != c.count {
			t.Errorf("%s forward %v: %d items, want %d", c.cond, c.forward, count, c.count)
		}
	}

	for _, key := range []string{`{"pk":{"S":"a"}}`, `{"pk":{"S":"b"}}`} {
		if _, got := svcRead(t, e, "Query", kce("pk = :a", ":a", "a")+`,"TableName":"svch","ExclusiveStartKey":`+key); got != exclusive {
			t.Errorf("hash-only table, start key %s: %q", key, got)
		}
	}
}

// The shape of a start key: one message, but for an index key attribute of
// the wrong type in a Scan of the index, named before anything else.
func TestServiceStartKeyShape(t *testing.T) {
	e := newServiceEngine(t)
	mismatch := func(name, actual, index string) string {
		return fmt.Sprintf("One or more parameter values were invalid: Type mismatch for Index Key %s Expected: S Actual: %s IndexName: %s", name, actual, index)
	}
	const short = engine.MsgStartKeyInvalid
	for _, c := range []struct{ index, key, query, scan string }{
		{"", `{}`, short, short},
		{"", `{"pk":{"S":"p"}}`, short, short},
		{"", `{"pk":{"S":"p"},"sk":{"N":"1"}}`, short, short},
		{"", `{"pk":{"S":"p"},"sk":{"S":""}}`, short, short},
		{"", `{"pk":{"S":"p"},"sk":{"S":"a"},"z":{"S":"a"}}`, short, short},
		{"", `{"pk":{"S":"p"},"sk":{"S":"a"}}`, "", ""},
		{"gsi", `{"pk":{"S":"p"},"sk":{"S":"a"},"g":{"S":"p"}}`, short, short},
		{"gsi", `{"pk":{"S":"p"},"sk":{"S":"a"},"g":{"S":"p"},"gs":{"SS":["a"]}}`, short, mismatch("gs", "SS", "gsi")},
		{"gsi", `{"pk":{"S":"p"},"g":{"S":"p"},"gs":{"N":"1"},"z":{"S":"a"}}`, short, mismatch("gs", "N", "gsi")},
		{"lsi", `{"pk":{"S":"p"},"sk":{"B":"YQ=="},"ls":{"S":"a"}}`, short, mismatch("sk", "B", "lsi")},
		{"lsi", `{"pk":{"S":"p"},"sk":{"S":"a"},"ls":{"S":"a"}}`, "", ""},
	} {
		members, hash := `"ExclusiveStartKey":`+c.key, "pk"
		if c.index != "" {
			members += fmt.Sprintf(`,"IndexName":%q`, c.index)
		}
		if c.index == "gsi" {
			hash = "g"
		}
		if _, got := svcRead(t, e, "Scan", members); got != c.scan {
			t.Errorf("Scan %q %s:\n got %q\nwant %q", c.index, c.key, got, c.scan)
		}
		if _, got := svcRead(t, e, "Query", members+","+kce(hash+" = :p", ":p", "p")); got != c.query {
			t.Errorf("Query %q %s:\n got %q\nwant %q", c.index, c.key, got, c.query)
		}
	}
	if _, got := svcRead(t, e, "Scan", `"ProjectionExpression":"sk.x","FilterExpression":"pk.x = :v","ExpressionAttributeValues":{":v":{"S":"a"}},"ExclusiveStartKey":{}`); got != svcScalar+"sk" {
		t.Errorf("Scan, paths before the start key, projection first: %q", got)
	}
}

// A Query that reads nothing costs one minimum read.
func TestServiceEmptyQueryCapacity(t *testing.T) {
	e := newServiceEngine(t)
	for _, c := range []struct {
		members string
		want    float64
	}{
		{kce("pk = :p", ":p", "p"), 0.5},
		{kce("pk = :p", ":p", "p") + `,"ConsistentRead":true`, 1},
		{kce("g = :p", ":p", "p") + `,"IndexName":"gsi"`, 0.5},
	} {
		out, msg := svcRead(t, e, "Query", c.members+`,"ReturnConsumedCapacity":"TOTAL"`)
		if msg != "" {
			t.Fatal(msg)
		}
		if got := float64(*out.(*api.QueryOutput).ConsumedCapacity.CapacityUnits); got != c.want {
			t.Errorf("%s: %v units, want %v", c.members, got, c.want)
		}
	}
}
