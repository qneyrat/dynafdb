package server_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/server"
)

const paramsTable = `{"TableName":"params","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],
	"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST"}`

// answer is one line for an answer: the error, or the errors of a batch.
func answer(st int, out map[string]any) string {
	msg, _ := out["message"].(string)
	if msg == "" {
		msg, _ = out["Message"].(string)
	}
	if rs, ok := out["CancellationReasons"].([]any); ok {
		var parts []string
		for _, r := range rs {
			m := r.(map[string]any)
			s := m["Code"].(string)
			if m["Message"] != nil {
				s += " " + m["Message"].(string)
			}
			if m["Item"] != nil {
				s += " with its item"
			}
			parts = append(parts, s)
		}
		return strings.Join(parts, " | ")
	}
	if st != 200 {
		typ, _ := out["__type"].(string)
		return typ[strings.LastIndexByte(typ, '#')+1:] + " " + msg
	}
	rs, _ := out["Responses"].([]any)
	var parts []string
	for _, r := range rs {
		e, _ := r.(map[string]any)["Error"].(map[string]any)
		if e == nil {
			parts = append(parts, "ok")
			continue
		}
		parts = append(parts, e["Code"].(string)+" "+e["Message"].(string))
	}
	return strings.Join(parts, " | ")
}

// TestPartiQLParameters: a parameter refused for its content fails its
// statement, one of the wrong JSON type the request (ExtendDB suite,
// tests/test_partiql_batch.py, test_partiql_transaction.py,
// test_partiql_numbers.py).
func TestPartiQLParameters(t *testing.T) {
	url := newEnv(t, server.AuthNone).url
	if st, out := post(t, url, "CreateTable", []byte(paramsTable)); st != 200 {
		t.Fatal(out)
	}
	const (
		read  = `{"Statement":"SELECT * FROM params WHERE pk = 'a'"}`
		blank = `{"Statement":"  ","Parameters":[{"N":"x"}]}`
		bad   = `{"Statement":"SELECT * FROM params WHERE pk = ","Parameters":[{"N":"x"}]}`
		notN  = "The parameter cannot be converted to a numeric value"
		wf    = "Statement wasn't well formed, can't be processed: Missing right-hand side expression of infix operator"
	)
	with := func(p string) string {
		return `{"Statement":"SELECT * FROM params WHERE pk = 'b' AND x = ?","Parameters":[` + p + `]}`
	}
	for _, c := range []struct{ op, body, want string }{
		{"ExecuteStatement", with(`{"N":"1e2147483648"}`), "ValidationException " + notN + ": 1e2147483648"},
		{"ExecuteStatement", with(`{"N":""}`), "ValidationException " + notN},
		{"ExecuteStatement", bad, "ValidationException " + notN + ": x"},
		{"BatchExecuteStatement", `{"Statements":[` + read + `,` + with(`{"SS":["a",null]}`) + `,` + blank + `,` + bad + `]}`,
			"ok | ValidationError One or more parameter values were invalid: An string set may not have a null string as a member | " +
				"ValidationError The statement was empty. | ValidationError " + notN + ": x"},
		{"BatchExecuteStatement", `{"Statements":[` + read + `,` + with(`{"SS":[1]}`) + `]}`,
			"SerializationException NUMBER_VALUE cannot be converted to String"},
		{"ExecuteTransaction", `{"TransactStatements":[` + read + `,` + with(`{"L":[{}]}`) + `]}`,
			"ValidationException Supplied AttributeValue is empty, must contain exactly one of the supported datatypes"},
		{"ExecuteTransaction", `{"TransactStatements":[{"Statement":"SELECT * FROM params WHERE pk = "},` + with(`{"SS":[]}`) + `]}`,
			"ValidationException Validation failed in TransactStatements[0]: " + wf},
		{"ExecuteTransaction", `{"TransactStatements":[` + blank + `]}`,
			"ValidationException ExecuteTransaction can not have empty statement."},
	} {
		st, out := post(t, url, c.op, []byte(c.body))
		if got := answer(st, out); got != c.want {
			t.Errorf("%s %s:\n got %s\nwant %s", c.op, c.body, got, c.want)
		}
	}

	// A list past its limit is echoed, its maps in the order of a Java map
	// filled as the request has them.
	list := strings.Repeat(","+read, 25)
	for body, want := range map[string]string{
		`{"M":{":e":{"S":"1"},":a":{"S":"2"}}}`: "m={:e=",
		`{"M":{":a":{"S":"2"},":e":{"S":"1"}}}`: "m={:a=",
	} {
		_, out := post(t, url, "BatchExecuteStatement", []byte(`{"Statements":[`+with(body)+list+`]}`))
		if msg, _ := out["message"].(string); !strings.Contains(msg, want) {
			t.Errorf("%s: %.400s, want %s", body, msg, want)
		}
	}
}

// TestPartiQLTransactionMembers: EXISTS, the depth of an item, the units and
// the token of an ExecuteTransaction (ExtendDB suite,
// tests/test_partiql_key_conditions.py, test_partiql_forms.py,
// test_partiql_item_depth.py, test_partiql_transaction.py).
func TestPartiQLTransactionMembers(t *testing.T) {
	url := newEnv(t, server.AuthNone).url
	if st, out := post(t, url, "CreateTable", []byte(paramsTable)); st != 200 {
		t.Fatal(out)
	}
	for _, k := range []string{"a", "b"} {
		if st, out := post(t, url, "PutItem", []byte(`{"TableName":"params","Item":{"pk":{"S":"`+k+`"},"n":{"N":"1"}}}`)); st != 200 {
			t.Fatal(out)
		}
	}
	txn := func(extra map[string]any, members ...any) (int, map[string]any) {
		in := map[string]any{"TransactStatements": members}
		for k, v := range extra {
			in[k] = v
		}
		body, _ := json.Marshal(in)
		return post(t, url, "ExecuteTransaction", body)
	}
	stmt := func(s string, params ...any) map[string]any {
		m := map[string]any{"Statement": s, "ReturnValuesOnConditionCheckFailure": "ALL_OLD"}
		if len(params) > 0 {
			m["Parameters"] = params
		}
		return m
	}
	deep := func(levels int) any {
		var v any = map[string]any{"S": "x"}
		for range levels {
			v = map[string]any{"L": []any{v}}
		}
		return v
	}
	update := stmt("UPDATE params SET x = 1 WHERE pk = 'a'")
	const failed = "ConditionalCheckFailed The conditional request failed"
	for _, c := range []struct {
		members []any
		want    string
	}{
		{[]any{stmt("EXISTS(SELECT * FROM params WHERE pk = 'gone' AND w IS MISSING)"), update}, "ok | ok"},
		{[]any{stmt("EXISTS(SELECT * FROM params WHERE pk = 'gone' AND w = 1)"), update}, failed + " | None"},
		{[]any{stmt("EXISTS(SELECT * FROM params WHERE pk = 'b' AND n = 2)"), update}, failed + " | None"},
		{[]any{update, stmt("EXISTS(SELECT * FROM params WHERE pk = 'gone' AND NOT pk.c = 1)")},
			"None | ValidationError Key attributes must be scalars; list random access '[]' and map lookup '.' are not allowed: Key: pk"},
		{[]any{stmt("DELETE FROM absent WHERE pk = 'a' RETURNING MODIFIED OLD *")}, "ResourceNotFound Requested resource not found"},
	} {
		st, out := txn(nil, c.members...)
		if rs, _ := out["Responses"].([]any); st == 200 && len(rs) == 0 {
			out["Responses"] = make([]any, 0)
			for range c.members {
				out["Responses"] = append(out["Responses"].([]any), map[string]any{})
			}
		}
		if got := answer(st, out); got != c.want {
			t.Errorf("%v:\n got %s\nwant %s", c.members, got, c.want)
		}
	}

	// An attribute holds 31 levels, a parameter 32: the item refuses it once
	// the condition of the write holds.
	const nested = "Nesting Levels have exceeded supported limits"
	insert := "INSERT INTO params VALUE {'pk': ?, 'x': ?}"
	batch, _ := json.Marshal(map[string]any{"Statements": []any{
		stmt(insert, map[string]any{"S": "d31"}, deep(31)), stmt(insert, map[string]any{"S": "d32"}, deep(32)),
		stmt(insert, map[string]any{"S": "a"}, deep(32)),
	}})
	st, out := post(t, url, "BatchExecuteStatement", batch)
	if got, want := answer(st, out), "ok | ValidationError "+nested+" | DuplicateItem Duplicate primary key exists in table"; got != want {
		t.Errorf("batch of deep items:\n got %s\nwant %s", got, want)
	}

	// The units are named; a token is bound to ReturnConsumedCapacity.
	token := map[string]any{"ClientRequestToken": "tok", "ReturnConsumedCapacity": "TOTAL"}
	for _, kind := range []string{"WriteCapacityUnits", "ReadCapacityUnits"} {
		_, out := txn(token, update)
		c, _ := out["ConsumedCapacity"].([]any)
		if len(c) != 1 || c[0].(map[string]any)["CapacityUnits"] != 2.0 || c[0].(map[string]any)[kind] != 2.0 {
			t.Errorf("ConsumedCapacity %v, want 2 %s", c, kind)
		}
	}
	if st, out := txn(map[string]any{"ClientRequestToken": "tok"}, update); !strings.HasPrefix(answer(st, out), "IdempotentParameterMismatchException") {
		t.Errorf("token without ReturnConsumedCapacity: %d %v", st, out)
	}
}
