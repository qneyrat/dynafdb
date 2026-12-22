package exec_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/index"
	"github.com/qneyrat/dynafdb/internal/partiql"
	"github.com/qneyrat/dynafdb/internal/partiql/exec"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/txn"
	"github.com/qneyrat/dynafdb/internal/types"
)

// These tests need only FoundationDB (no DynamoDB Local, nothing in tmp/):
// the behaviors they pin come from internal/partiql/exec/doc.go.

type env struct {
	t   *testing.T
	eng *engine.Engine
	x   *exec.Executor
}

// newEnv creates table "ptx" (pk S, sk N) with the items a/1, a/2, a/3, b/1,
// b/2 (v = sk).
func newEnv(t *testing.T) *env {
	t.Helper()
	ctx := context.Background()
	db := fdbtest.Open(t)
	cat, err := catalog.New(ctx, db, catalog.Config{Region: "us-east-1", Account: "000000000000"})
	if err != nil {
		t.Fatal(err)
	}
	eng := engine.New(cat)
	eng.AddHook(index.Hook{})
	tx, err := txn.New(ctx, eng)
	if err != nil {
		t.Fatal(err)
	}
	_, err = cat.CreateTable(ctx, &api.CreateTableInput{
		TableName: api.Ptr("ptx"),
		AttributeDefinitions: []api.AttributeDefinition{
			{AttributeName: api.Ptr("pk"), AttributeType: api.Ptr(api.ScalarAttributeType("S"))},
			{AttributeName: api.Ptr("sk"), AttributeType: api.Ptr(api.ScalarAttributeType("N"))},
		},
		KeySchema: []api.KeySchemaElement{
			{AttributeName: api.Ptr("pk"), KeyType: api.Ptr(api.KeyType("HASH"))},
			{AttributeName: api.Ptr("sk"), KeyType: api.Ptr(api.KeyType("RANGE"))},
		},
		BillingMode: api.Ptr(api.BillingModePayPerRequest),
	})
	if err != nil {
		t.Fatal(err)
	}
	e := &env{t: t, eng: eng, x: &exec.Executor{Engine: eng, Txn: tx}}
	for _, k := range []string{"a/1", "a/2", "a/3", "b/1", "b/2"} {
		pk, sk, _ := strings.Cut(k, "/")
		e.exec(fmt.Sprintf("INSERT INTO ptx VALUE {'pk': '%s', 'sk': %s, 'v': %s}", pk, sk, sk))
	}
	return e
}

func (e *env) exec(st string) []types.Item {
	e.t.Helper()
	out, err := e.x.ExecuteStatement(context.Background(), &api.ExecuteStatementInput{Statement: api.Ptr(st)})
	if err != nil {
		e.t.Fatalf("%s: %v", st, err)
	}
	return out.Items
}

func (e *env) execErr(st string) error {
	_, err := e.x.ExecuteStatement(context.Background(), &api.ExecuteStatementInput{Statement: api.Ptr(st)})
	return err
}

// has reports whether item pk/sk exists.
func (e *env) has(pk string, sk int) bool {
	e.t.Helper()
	out, err := e.eng.GetItem(context.Background(), &api.GetItemInput{TableName: api.Ptr("ptx"),
		Key: types.Item{"pk": types.S(pk), "sk": types.N(fmt.Sprint(sk))}, ConsistentRead: api.Ptr(true)})
	if err != nil {
		e.t.Fatal(err)
	}
	return out.Item != nil
}

func keysOf(items []types.Item) []string {
	var out []string
	for _, it := range items {
		out = append(out, it["pk"].S+"/"+it["sk"].N)
	}
	return out
}

func transact(e *env, token string, sts ...string) (*api.ExecuteTransactionOutput, error) {
	in := &api.ExecuteTransactionInput{}
	for _, s := range sts {
		in.TransactStatements = append(in.TransactStatements, api.ParameterizedStatement{Statement: api.Ptr(s)})
	}
	if token != "" {
		in.ClientRequestToken = api.Ptr(token)
	}
	return e.x.ExecuteTransaction(context.Background(), in)
}

func reasons(t *testing.T, err error) []string {
	t.Helper()
	pe, ok := protocol.AsError(err)
	if !ok || pe.Name() != "TransactionCanceledException" {
		t.Fatalf("got %v, want TransactionCanceledException", err)
	}
	b, _ := json.Marshal(pe.Extra["CancellationReasons"])
	var rs []protocol.CancellationReason
	_ = json.Unmarshal(b, &rs)
	var out []string
	for _, r := range rs {
		out = append(out, r.Code)
	}
	return out
}

func wantValidation(t *testing.T, err error, msg string) {
	t.Helper()
	pe, ok := protocol.AsError(err)
	if !ok || pe.Name() != "ValidationException" || !strings.Contains(pe.Message, msg) {
		t.Fatalf("got %v, want ValidationException %q", err, msg)
	}
}

// ExecuteTransaction stages every member before anything runs: a failed
// condition, a duplicate INSERT or a member on a missing table cancels the
// whole transaction and writes nothing; a token replays the first answer.
func TestTransactionStaging(t *testing.T) {
	e := newEnv(t)
	if _, err := transact(e, "", "INSERT INTO ptx VALUE {'pk': 'c', 'sk': 1}", "UPDATE ptx SET v = 10 WHERE pk = 'a' AND sk = 1"); err != nil {
		t.Fatal(err)
	}
	if !e.has("c", 1) || e.exec("SELECT v FROM ptx WHERE pk = 'a' AND sk = 1")[0]["v"].N != "10" {
		t.Fatal("committed transaction not applied")
	}

	_, err := transact(e, "", "INSERT INTO ptx VALUE {'pk': 'c', 'sk': 2}", "DELETE FROM ptx WHERE pk = 'b' AND sk = 1",
		"UPDATE ptx SET v = 5 WHERE pk = 'a' AND sk = 2 AND v = 99")
	if got := reasons(t, err); !slices.Equal(got, []string{"None", "None", "ConditionalCheckFailed"}) {
		t.Fatalf("reasons %v", got)
	}
	if e.has("c", 2) || !e.has("b", 1) {
		t.Fatal("a cancelled transaction wrote")
	}

	_, err = transact(e, "", "INSERT INTO ptx VALUE {'pk': 'c', 'sk': 3}", "INSERT INTO ptx VALUE {'pk': 'a', 'sk': 3}")
	if got := reasons(t, err); !slices.Equal(got, []string{"None", "DuplicateItem"}) {
		t.Fatalf("duplicate INSERT reasons %v", got)
	}
	if e.has("c", 3) {
		t.Fatal("a cancelled transaction wrote")
	}

	_, err = transact(e, "", "INSERT INTO ptx VALUE {'pk': 'c', 'sk': 4}", "INSERT INTO nope VALUE {'pk': 'x'}")
	if got := reasons(t, err); len(got) != 2 || got[0] != "None" || got[1] == "None" {
		t.Fatalf("missing table reasons %v", got)
	}
	if e.has("c", 4) {
		t.Fatal("a transaction with a member on a missing table wrote")
	}

	_, err = transact(e, "", "SELECT * FROM ptx WHERE pk = 'a' AND sk = 1", "INSERT INTO ptx VALUE {'pk': 'c', 'sk': 5}")
	wantValidation(t, err, exec.MsgTxnMixed)
	if e.has("c", 5) {
		t.Fatal("a mixed transaction wrote")
	}

	// A token answers the first outcome again (no DuplicateItem the second
	// time), and refuses another request.
	for range 2 {
		if _, err := transact(e, "tok-1", "INSERT INTO ptx VALUE {'pk': 'c', 'sk': 6}"); err != nil {
			t.Fatal(err)
		}
	}
	_, err = transact(e, "tok-1", "INSERT INTO ptx VALUE {'pk': 'c', 'sk': 7}")
	if pe, ok := protocol.AsError(err); !ok || pe.Name() != "IdempotentParameterMismatchException" || pe.Message != exec.MsgTokenMismatch {
		t.Fatalf("token reused: %v", err)
	}
	if e.has("c", 7) {
		t.Fatal("mismatched token wrote")
	}

	out, err := transact(e, "", "SELECT * FROM ptx WHERE pk = 'b' AND sk = 2", "SELECT * FROM ptx WHERE pk = 'a' AND sk = 1", "SELECT * FROM ptx WHERE pk = 'z' AND sk = 1")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, r := range out.Responses {
		if r.Item == nil {
			got = append(got, "-")
		} else {
			got = append(got, r.Item["pk"].S+"/"+r.Item["sk"].N)
		}
	}
	if !slices.Equal(got, []string{"b/2", "a/1", "-"}) {
		t.Fatalf("read transaction %v", got)
	}
}

// BatchExecuteStatement: only the statements that translate count for the
// read/write mix (a read whose key values fit, even if refused later; a
// write whose key is found); two statements on one item refuse the batch;
// other errors are per statement.
func TestBatchCounting(t *testing.T) {
	e := newEnv(t)
	batch := func(sts ...string) (*api.BatchExecuteStatementOutput, error) {
		in := &api.BatchExecuteStatementInput{}
		for _, s := range sts {
			in.Statements = append(in.Statements, api.BatchStatementRequest{Statement: api.Ptr(s)})
		}
		return e.x.BatchExecuteStatement(context.Background(), in)
	}
	_, err := batch("SELECT * FROM ptx WHERE pk = 'a' AND sk = 1", "INSERT INTO ptx VALUE {'pk': 'd', 'sk': 1}")
	wantValidation(t, err, exec.MsgBatchMixed)
	if e.has("d", 1) {
		t.Fatal("refused batch wrote")
	}
	// A partial key read still counts as a read.
	_, err = batch("SELECT * FROM ptx WHERE pk = 'a'", "INSERT INTO ptx VALUE {'pk': 'd', 'sk': 1}")
	wantValidation(t, err, exec.MsgBatchMixed)
	// A write without its key does not count: no mix, its own error.
	out, err := batch("SELECT * FROM ptx WHERE pk = 'a' AND sk = 2", "INSERT INTO ptx VALUE {'v': 1}")
	if err != nil {
		t.Fatal(err)
	}
	if r := out.Responses; r[0].Error != nil || r[0].Item["sk"].N != "2" || r[1].Error == nil || string(*r[1].Error.Code) != "ValidationError" {
		t.Fatalf("responses %+v", r)
	}
	_, err = batch("UPDATE ptx SET v = 1 WHERE pk = 'a' AND sk = 1", "DELETE FROM ptx WHERE pk = 'a' AND sk = 1")
	wantValidation(t, err, exec.MsgBatchDuplicates)
	out, err = batch("  ", "INSERT INTO ptx VALUE {'pk': 'd', 'sk': 2}", "INSERT INTO ptx VALUE {'pk': 'a', 'sk': 1}",
		"UPDATE ptx SET v = 7 WHERE pk = 'b' AND sk = 1 AND v = 99")
	if err != nil {
		t.Fatal(err)
	}
	codes := []string{}
	for _, r := range out.Responses {
		if r.Error == nil {
			codes = append(codes, "ok")
		} else {
			codes = append(codes, string(*r.Error.Code))
		}
	}
	if !slices.Equal(codes, []string{"ValidationError", "ok", "DuplicateItem", "ConditionalCheckFailed"}) || *out.Responses[0].Error.Message != exec.MsgStatementEmpty {
		t.Fatalf("per-statement errors %v", codes)
	}
	if !e.has("d", 2) {
		t.Fatal("the valid statement of the batch did not run")
	}
}

// ORDER BY orders the key reads: partitions by the partition key term,
// each partition by the sort key term; without a sort key term a
// partition comes in descending order (the real service, per the ExtendDB
// suite; not verified by us).
func TestOrderBy(t *testing.T) {
	e := newEnv(t)
	cases := []struct {
		st   string
		want []string
	}{
		{"SELECT * FROM ptx WHERE pk IN ['b', 'a'] ORDER BY pk", []string{"a/3", "a/2", "a/1", "b/2", "b/1"}},
		{"SELECT * FROM ptx WHERE pk IN ['b', 'a'] ORDER BY pk DESC", []string{"b/2", "b/1", "a/3", "a/2", "a/1"}},
		{"SELECT * FROM ptx WHERE pk IN ['b', 'a'] ORDER BY pk, sk", []string{"a/1", "a/2", "a/3", "b/1", "b/2"}},
		{"SELECT * FROM ptx WHERE pk = 'a' ORDER BY sk DESC", []string{"a/3", "a/2", "a/1"}},
		{"SELECT * FROM ptx WHERE pk = 'a' ORDER BY sk", []string{"a/1", "a/2", "a/3"}},
		{"SELECT * FROM ptx WHERE pk = 'a' AND sk > 1 ORDER BY sk DESC", []string{"a/3", "a/2"}},
	}
	for _, c := range cases {
		if got := keysOf(e.exec(c.st)); !slices.Equal(got, c.want) {
			t.Errorf("%s: %v, want %v", c.st, got, c.want)
		}
	}
	wantValidation(t, e.execErr("SELECT * FROM ptx ORDER BY pk"), partiql.MsgOrderByWhere)
	wantValidation(t, e.execErr("SELECT * FROM ptx WHERE pk = 'a' ORDER BY v"), "Attribute v in ORDER BY clause must be part of the primary key")
	wantValidation(t, e.execErr("SELECT * FROM ptx WHERE v = 1 ORDER BY pk"), partiql.MsgOrderByHash)
}
