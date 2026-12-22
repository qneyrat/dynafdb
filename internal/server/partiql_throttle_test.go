package server_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx/fdbtest"
	"github.com/qneyrat/dynafdb/internal/server"
	"github.com/qneyrat/dynafdb/internal/throttle"
)

// Call.Tables and Call.Index see the tables named in PartiQL statements
// (and the index of a SELECT on "t"."i"); a statement that does not parse
// names nothing.
func TestInterceptorPartiQLTables(t *testing.T) {
	e := newSeamEnv(t)
	for _, name := range []string{"pqa", "pqb"} {
		if code, body := ddbPost(t, e.url, "CreateTable", `{"TableName":"`+name+`","BillingMode":"PAY_PER_REQUEST",
			"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],
			"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],
			"GlobalSecondaryIndexes":[{"IndexName":"byg","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]}`); code != 200 {
			t.Fatalf("create %s: %d %s", name, code, body)
		}
	}
	cases := []struct {
		op, body string
		tables   []string
		index    string
	}{
		{"ExecuteStatement", `{"Statement":"INSERT INTO \"pqa\" VALUE {'pk': 'a', 'g': 'x'}"}`, []string{"pqa"}, ""},
		{"ExecuteStatement", `{"Statement":"SELECT * FROM \"pqb\".\"byg\" WHERE g = 'x'"}`, []string{"pqb"}, "byg"},
		{"ExecuteStatement", `{"Statement":"SELEC * FROM pqa"}`, nil, ""},
		{"BatchExecuteStatement", `{"Statements":[{"Statement":"UPDATE pqb SET v = 1 WHERE pk = 'a'"},{"Statement":"DELETE FROM pqa WHERE pk = 'b'"}]}`, []string{"pqa", "pqb"}, ""},
		{"ExecuteTransaction", `{"TransactStatements":[{"Statement":"EXISTS(SELECT * FROM pqb WHERE pk = 'a' AND v = 1)"},{"Statement":"UPDATE pqa SET v = 2 WHERE pk = 'a'"}]}`, []string{"pqa", "pqb"}, ""},
	}
	for _, c := range cases {
		ddbPost(t, e.url, c.op, c.body)
		got := e.rec.last(t)
		if got.op != c.op || !slices.Equal(got.tables, c.tables) || got.index != c.index {
			t.Errorf("%s %s: tables %v index %q, want %v %q", c.op, c.body, got.tables, got.index, c.tables, c.index)
		}
	}
}

// PartiQL requests are throttled like the operations they stand for:
// ExecuteStatement as GetItem/Query or PutItem on its table (or GSI),
// ExecuteTransaction as a transaction (one reason per statement), each
// statement of BatchExecuteStatement on its own (its Error entry).
func TestThrottlePartiQLHTTP(t *testing.T) {
	ctx := context.Background()
	db := fdbtest.Open(t)
	p := newThrottlePod(t, db, throttle.Config{BurstSeconds: 2})
	c := p.client
	provisionedTable(t, c, "pqw", 50, 1, &ddb.ProvisionedThroughput{ReadCapacityUnits: aws.Int64(1), WriteCapacityUnits: aws.Int64(50)})
	provisionedTable(t, c, "pqo", 50, 50, nil)
	if _, err := putUntilThrottled(t, c, "pqw", "g", 20); err == nil {
		t.Fatal("pqw not throttled")
	}
	exec := func(st string) error {
		_, err := c.ExecuteStatement(ctx, &dynamodb.ExecuteStatementInput{Statement: aws.String(st)})
		return err
	}
	var pe *ddb.ProvisionedThroughputExceededException
	err := exec(`INSERT INTO "pqw" VALUE {'pk': 'new', 'g': 'g'}`)
	if !errors.As(err, &pe) || aws.ToString(pe.Message) != throttle.MsgTable {
		t.Fatalf("INSERT on a throttled table: %v", err)
	}
	if out, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("pqw"), Key: map[string]ddb.AttributeValue{"pk": s("new")}}); err != nil || out.Item != nil {
		t.Fatalf("refused INSERT wrote the item: %v %v", out, err) // refused before execution
	}
	if err := exec(`SELECT * FROM "pqw" WHERE pk = 'k0'`); err != nil {
		t.Fatalf("reads are not throttled: %v", err)
	}
	// The GSI read bucket (1 RCU) drains, then SELECT on the index is
	// refused while the base table still reads.
	refused := false
	for i := 0; i < 20 && !refused; i++ {
		refused = errors.As(exec(`SELECT * FROM "pqw"."gsi" WHERE gk = 'g'`), &pe)
	}
	if !refused {
		t.Fatal("SELECT on the GSI never throttled")
	}
	if err := exec(`SELECT * FROM "pqw" WHERE pk = 'k1'`); err != nil {
		t.Fatalf("base table read after the GSI throttled: %v", err)
	}

	_, err = c.ExecuteTransaction(ctx, &dynamodb.ExecuteTransactionInput{TransactStatements: []ddb.ParameterizedStatement{
		{Statement: aws.String(`INSERT INTO "pqo" VALUE {'pk': 't1'}`)},
		{Statement: aws.String(`INSERT INTO "pqw" VALUE {'pk': 't2'}`)},
	}})
	var tc *ddb.TransactionCanceledException
	if !errors.As(err, &tc) || len(tc.CancellationReasons) != 2 ||
		aws.ToString(tc.CancellationReasons[0].Code) != "None" || aws.ToString(tc.CancellationReasons[1].Code) != "ProvisionedThroughputExceeded" {
		t.Fatalf("ExecuteTransaction: %v", err)
	}

	var sts []ddb.BatchStatementRequest
	for i := range 3 {
		sts = append(sts, ddb.BatchStatementRequest{Statement: aws.String(fmt.Sprintf(`INSERT INTO "pqo" VALUE {'pk': 'b%d'}`, i))})
	}
	sts = append(sts, ddb.BatchStatementRequest{Statement: aws.String(`INSERT INTO "pqw" VALUE {'pk': 'b9'}`)})
	out, err := c.BatchExecuteStatement(ctx, &dynamodb.BatchExecuteStatementInput{Statements: sts})
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range out.Responses {
		switch {
		case i < 3 && r.Error != nil:
			t.Errorf("statement %d on pqo: %+v", i, r.Error)
		case i == 3 && (r.Error == nil || r.Error.Code != ddb.BatchStatementErrorCodeEnumProvisionedThroughputExceeded || aws.ToString(r.TableName) != "pqw"):
			t.Errorf("statement on pqw: %+v %v", r.Error, aws.ToString(r.TableName))
		}
	}
	if pt, err := c.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("pqw"), Key: map[string]ddb.AttributeValue{"pk": s("b9")}}); err != nil || pt.Item != nil {
		t.Fatalf("throttled batch statement wrote: %v %v", pt, err)
	}
}

// throttledURL starts a server with throttling on (the binary's default)
// and returns its URL.
func throttledURL(t *testing.T) string {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	db := fdbtest.Open(t)
	cat, err := catalog.New(ctx, db, catalog.Config{Region: "us-east-1", Account: "123456789012"})
	if err != nil {
		t.Fatal(err)
	}
	srv, err := server.New(server.Config{Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Throttle: &throttle.Config{Context: ctx}}, cat, engine.New(cat))
	if err != nil {
		t.Fatal(err)
	}
	hs := httptest.NewServer(srv)
	t.Cleanup(func() { hs.Close(); cancel(); srv.Throttler().Wait() })
	return hs.URL
}

// With throttling on, every PartiQL request is parsed by the interceptor
// first: the goldens answer exactly as without it (on-demand tables), and
// malformed bodies get the handler's answer, never a 500.
func TestPartiQLThrottledSameAnswers(t *testing.T) {
	url := throttledURL(t)
	replayPartiQLOracle(t, url)
	for _, c := range []struct{ op, body string }{
		{"ExecuteStatement", `{"Statement":""}`},
		{"ExecuteStatement", `{"Statement":"   "}`},
		{"ExecuteStatement", `{}`},
		{"ExecuteStatement", `{"Statement":5}`},
		{"ExecuteStatement", `{"Statement":"SELECT * FROM \"partiql_oh\".\"nope\" WHERE pk = 'a'"}`},
		{"BatchExecuteStatement", `{"Statements":[{}]}`},
		{"BatchExecuteStatement", `{"Statements":"x"}`},
		{"BatchExecuteStatement", `{"Statements":[{"Statement":" "}]}`},
		{"ExecuteTransaction", `{"TransactStatements":[{"Statement":""},{"Statement":"INSERT INTO partiql_oh VALUE {'pk': 'zz'}"}]}`},
		{"ExecuteTransaction", `{"TransactStatements":[{"Statement":"EXISTS(SELECT"}]}`},
	} {
		code, body := ddbPost(t, url, c.op, c.body)
		if code >= 500 || code == 200 && strings.Contains(c.body, `"Statement":""`) {
			t.Errorf("%s %s: %d %s", c.op, c.body, code, body)
		}
	}
}
