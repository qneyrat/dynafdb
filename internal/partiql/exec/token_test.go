package exec_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// A ClientRequestToken compares statements by what they do, their WHERE
// without the key as it is nested (ExtendDB suite,
// tests/test_transact_token_return_fields.py). A request that is not a
// replay is refused, and neither runs.
func TestTokenStatements(t *testing.T) {
	e := newEnv(t)
	const key = "pk = 'a' AND sk = 1"
	up := func(where string) string { return "UPDATE ptx SET n = 1 WHERE " + where }
	nested := func(n string) string {
		return "UPDATE ptx SET n = " + n + " WHERE " + key + " AND " + strings.Repeat("(", 98) + "v = 1" + strings.Repeat(" AND v = 1) = TRUE", 98)
	}
	for i, c := range []struct {
		first, second string
		replay        bool
	}{
		{up(key), "update \"ptx\" set n=1.0 where sk = 1.0 and pk = 'a'", true},
		{up(key), "UPDATE ptx SET n = 2 WHERE " + key, false},
		{up(key), up(key + " AND v = 1"), false},
		{up(key), "UPDATE ptx SET n = 1 WHERE pk = 'a' AND sk = 2", false},
		{up(key), "UPDATE ptx SET m = 1 WHERE " + key, false},
		{up(key + " AND v = 1 AND v < 2 AND v < 3"), up("v = 1 AND pk = 'a' AND v < 2 AND sk = 1 AND v < 3"), true},
		{up(key + " AND v = 1 AND v < 2 AND v < 3"), up(key + " AND v = 1 AND (v < 2 AND v < 3)"), false},
		{up(key + " AND v = 1"), up(key + " AND 1 = v"), false},
		{up(key + " AND (v = 1) = TRUE"), up(key + " AND (v = 1) = TRUE"), true},
		{up(key + " AND (v = 1) = TRUE"), up(key + " AND v = 1"), false},
		{up(key + " AND (v = 1) = TRUE"), up(key + " AND (v = 1) <> FALSE"), false},
		{up(key + " AND (v = 1) = TRUE"), up(key + " AND (v = 1) = TRUE = TRUE"), false},
		{up(key + " AND (v = 2) = FALSE"), up(key + " AND NOT v = 2"), false},
		{up(key + " AND (v = 2) = FALSE"), up(key + " AND (v = 2) = TRUE = FALSE"), false},
		{up(key + " AND NOT zz IS NOT MISSING"), up(key + " AND zz IS MISSING"), false},
		{nested("1"), nested("1.0"), true},
		{"DELETE FROM ptx WHERE pk = 'z' AND sk = 1", "DELETE FROM ptx WHERE sk = 1 AND pk = 'z'", true},
		{"DELETE FROM ptx WHERE pk = 'z' AND sk = 1 AND v = 1", "DELETE FROM ptx WHERE pk = 'z' AND sk = 1", false},
		{"DELETE FROM ptx WHERE pk = 'z' AND sk = 1 AND v = 1", "DELETE FROM ptx WHERE pk = 'z' AND sk = 1 AND v = 2", false},
	} {
		tok := fmt.Sprint("t", i)
		if _, err := transact(e, tok, c.first); err != nil {
			t.Fatalf("%s: %v", c.first, err)
		}
		_, err := transact(e, tok, c.second)
		if c.replay && err != nil || !c.replay && !protocol.IsError(err, "IdempotentParameterMismatchException") {
			t.Errorf("%s\n%s\nreplay %v, got %v", c.first, c.second, c.replay, err)
		}
	}
}

// The token of a statement also answers the TransactWriteItems that has the
// same members, and no other.
func TestTokenStatementThenWrite(t *testing.T) {
	e := newEnv(t)
	k := func(pk string) types.Item { return types.Item{"pk": types.S(pk), "sk": types.N("1")} }
	tbl := api.Ptr("ptx")
	vals := types.Values{":v": types.N("1"), ":w": types.N("2"), ":x": types.N("3")}
	up := func(cond string, vals types.Values) api.TransactWriteItem {
		return api.TransactWriteItem{Update: &api.Update{TableName: tbl, Key: k("a"), UpdateExpression: api.Ptr("SET n = :v"),
			ConditionExpression: &cond, ExpressionAttributeValues: vals}}
	}
	del := func(cond *string) api.TransactWriteItem {
		d := &api.Delete{TableName: tbl, Key: k("z"), ConditionExpression: cond}
		if cond != nil {
			d.ExpressionAttributeValues = types.Values{":v": types.N("1")}
		}
		return api.TransactWriteItem{Delete: d}
	}
	one := types.Values{":v": types.N("1")}
	for i, c := range []struct {
		statement string
		member    api.TransactWriteItem
		replay    bool
	}{
		{"INSERT INTO ptx VALUE {'pk': 'n1', 'sk': 1}", api.TransactWriteItem{Put: &api.Put{TableName: tbl, Item: k("n1"), ConditionExpression: api.Ptr("attribute_not_exists(pk)")}}, true},
		{"INSERT INTO ptx VALUE {'pk': 'n2', 'sk': 1}", api.TransactWriteItem{Put: &api.Put{TableName: tbl, Item: k("n2")}}, false},
		{"UPDATE ptx SET n = 1 WHERE pk = 'a' AND sk = 1", up("attribute_exists(pk)", one), true},
		{"UPDATE ptx SET n = 1 WHERE pk = 'a' AND sk = 1 AND v = 1 AND v < 2 AND v < 3", up("attribute_exists(pk) AND ((v = :v AND v < :w) AND v < :x)", vals), true},
		{"UPDATE ptx SET n = 1 WHERE pk = 'a' AND sk = 1 AND v = 1 AND v < 2 AND v < 3", up("attribute_exists(pk) AND v = :v AND v < :w AND v < :x", vals), false},
		{"UPDATE ptx SET n = 1 WHERE pk = 'a' AND sk = 1 AND (v = 1) = TRUE", up("attribute_exists(pk) AND v = :v", one), false},
		{"DELETE FROM ptx WHERE pk = 'z' AND sk = 1 AND v = 1", del(api.Ptr("v = :v")), true},
		{"DELETE FROM ptx WHERE pk = 'z' AND sk = 1 AND v = 1", del(api.Ptr("attribute_not_exists(pk) OR v = :v")), false},
		{"DELETE FROM ptx WHERE pk = 'z' AND sk = 1", del(nil), true},
	} {
		tok := fmt.Sprint("t", i)
		if _, err := transact(e, tok, c.statement); err != nil {
			t.Fatalf("%s: %v", c.statement, err)
		}
		_, err := e.x.Txn.TransactWriteItems(context.Background(), &api.TransactWriteItemsInput{ClientRequestToken: &tok, TransactItems: []api.TransactWriteItem{c.member}}, nil)
		if c.replay && err != nil || !c.replay && !protocol.IsError(err, "IdempotentParameterMismatchException") {
			t.Errorf("%d %s: replay %v, got %v", i, c.statement, c.replay, err)
		}
	}
}
