package partiql

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/expr"
	"github.com/qneyrat/dynafdb/internal/number"
	"github.com/qneyrat/dynafdb/internal/types"
)

func analyze(t *testing.T, stmt string, params []types.AV, txn bool) (*Plan, error) {
	t.Helper()
	st, err := Parse(stmt)
	if err != nil {
		return nil, err
	}
	p, err := Analyze(st, params, Options{Transaction: txn})
	if err == nil && p.ListErr != nil {
		return nil, p.ListErr
	}
	return p, err
}

// Messages checked on DynamoDB Local (see testdata/gen_oracle.py for the
// replayed corpus; these pin the pure layer).
func TestJavaDecimal(t *testing.T) {
	for in, want := range map[string]string{
		"1.50": "1.50", "1e2": "1E+2", "12e3": "1.2E+4", "0.0": "0.0", "0": "0", "1.0e1": "10",
		"007": "7", "0.0000001": "1E-7", "1e-7": "1E-7", "1e0": "1", "0.000001": "0.000001", "0e2": "0E+2",
	} {
		if got := javaDecimal(in, false); got != want {
			t.Errorf("javaDecimal(%q) = %q, want %q", in, got, want)
		}
	}
	if got := javaDecimal("1e2", true); got != "-1E+2" {
		t.Errorf("javaDecimal(-1e2) = %q", got)
	}
}

func TestAnalyzeMessages(t *testing.T) {
	for _, c := range []struct {
		stmt, want string
		params     []types.AV
	}{
		// Syntax errors: the reason of the service's parser (ExtendDB
		// suite, measured on Amazon DynamoDB; DynamoDB Local repeats the
		// statement instead).
		{"SELEC * FROM tbl", MsgSyntaxPrefix + "Expected data manipulation", nil},
		{"SELECT * FROM tbl WHERE a = 1 # note", MsgSyntaxPrefix, nil},
		{"SELECT * FROM tbl WHERE a = (1 AND b = 1e99999999999", MsgSyntaxPrefix, nil},
		{"SELECT * FROM tbl WHERE a = 1 AND", MsgSyntaxPrefix + "Missing right-hand side expression of infix operator", nil},
		{"SELECT * FROM tbl WHERE a = (1", MsgSyntaxPrefix + "Expected RIGHT_PAREN", nil},
		{"SELECT * FROM tbl WHERE a = ]", MsgSyntaxPrefix + "Unexpected term", nil},
		{"SELECT * FROM tbl WHERE a = WHERE", MsgSyntaxPrefix + "Unexpected keyword", nil},
		{"SELECT * FROM tbl WHERE a = AND", MsgSyntaxPrefix + "Unexpected operator", nil},
		{"SELECT * FROM tbl WHERE a = 1 1", MsgSyntaxPrefix + "Unexpected token after expression", nil},
		{"SELECT * FROM tbl WHERE m.select = 1", MsgSyntaxPrefix + "Invalid path dot component", nil},
		{"SELECT * FROM tbl AT 1", MsgSyntaxPrefix + "Expected identifier for AT-alias", nil},
		{"SELECT * FROM tbl WHERE a BETWEEN 1", MsgSyntaxPrefix + "Expected AND keyword", nil},
		{"SELECT * FROM tbl WHERE a IS FOO", MsgSyntaxPrefix + "Expected type name", nil},
		{"UPDATE WHERE a = 1", MsgSyntaxPrefix + "Expected identifier for simple path", nil},
		{"UPDATE tbl SET m[k.j] = 1 WHERE pk = 'a'", MsgSyntaxPrefix + "Invalid path component for simple path", nil},
		{"DELETE FROM tbl WHERE pk = 'a' RETURNING ALL", MsgSyntaxPrefix + "Expected ( MODIFIED | ALL ) ( NEW | OLD ) in each returning element.", nil},
		{"INSERT INTO tbl {'pk': 'a'}", MsgInsertMany, nil},
		{"SELECT * FROM tbl WHERE a IS INT", "Unsupported data type for IS operator: IntegerType. Supported data types are [MISSING, NULL, BOOLEAN, BLOB, STRING, NUMERIC, STRUCT, TUPLE, LIST] at 1:25:1", nil},
		{"SELECT * FROM tbl WHERE foo(a)", "Unrecognized function: foo at 1:25:3", nil},
		{"SELECT * FROM tbl AS t", MsgAliasing, nil},
		{"SELECT * FROM tbl WHERE pk = 'a' LIMIT 1", "Unsupported clause: LIMIT at 1:40:1", nil},
		{"SELECT COUNT(*) FROM tbl", "Unexpected path component at 1:8:5", nil},
		{"SELECT * FROM \"xx\"", MsgTableNameRule, nil},
		{"SELECT * FROM \"tbl\".\"a\".\"b\"", MsgFromComponents, nil},
		{"SELECT * FROM tbl WHERE x = 1e999", "Number overflow. Attempting to store a number with magnitude larger than supported range under root", nil},
		{"SELECT * FROM tbl WHERE x = -0.0", "Negative zero decimal is not supported under key root at 1:30:3", nil},
		{"SELECT * FROM tbl WHERE x = `1`", "Ion Literals are not supported: INT under key root at 1:29:3", nil},
		{"SELECT * FROM tbl WHERE foo([?])", "Unsupported data type: Parameter under key root[0] at 1:30:1", []types.AV{types.N("1")}},
		{"SELECT * FROM tbl WHERE x = MISSING", MsgMissingCompare, nil},
		{"SELECT * FROM tbl WHERE x LIKE 'a'", "Unsupported operator in Condition Expression. Operator: like", nil},
		{"SELECT * FROM tbl WHERE a = a", "The first operand must be distinct from the remaining operands for this operator or function; operator: =, first operand: [a]", nil},
		{"SELECT * FROM tbl WHERE a BETWEEN 9 AND 1", "The BETWEEN operator requires upper bound to be greater than or equal to lower bound; lower bound operand: AttributeValue: {N:9}, upper bound operand: AttributeValue: {N:1}", nil},
		{"SELECT * FROM tbl WHERE a = ?", MsgParameters, nil},
		{"SELECT * FROM tbl WHERE a = 1", MsgParameters, []types.AV{types.N("1")}},
		{"SELECT * FROM tbl WHERE x", MsgWhereBoolean, nil},
		{"SELECT * FROM tbl WHERE pk = 'a' AND (a)", MsgAndOrArgs, nil},
		{"SELECT * FROM tbl WHERE " + strings.Repeat("NOT ", 300) + "a = 1", MsgTooManyOps, nil},
		{"INSERT INTO tbl VALUE [1]", MsgInsertFormat + " at 1:23:1", nil},
		{"INSERT INTO tbl VALUE {'pk': 'a', 'x': <<1, 1.0>>}", "One or more parameter values were invalid: Input collection [1, 1.0] contains duplicates! under root", nil},
		{"UPDATE tbl SET v = {'k': [<<-1e2, 12e3, 0.0000001>>, <<1.50, 1.5>>]} WHERE pk = 'a'", "One or more parameter values were invalid: Input collection [1.50, 1.5] contains duplicates! under root.k[1]", nil},
		{"UPDATE tbl SET v = <<'a', 'b', 'a'>> WHERE pk = 'a'", "One or more parameter values were invalid: Input collection [a, b, a] contains duplicates.", nil},
		{"INSERT INTO tbl VALUE {'pk': 'a', 'x': [1, {'y': 1e126}]}", "Number overflow. Attempting to store a number with magnitude larger than supported range under root[1].y", nil},
		{"SELECT * FROM tbl WHERE a IN ((pk, 1))", "Unsupported data type: Id under key root[0] at 1:32:2", nil},
		{"INSERT INTO tbl VALUE {'pk': pk}", "Unsupported data type: pk under key root at 1:30:2", nil},
		{"INSERT INTO tbl VALUE {'pk': 'a', 'x': <<>>}", "Empty bags are not supported", nil},
		{"INSERT INTO tbl VALUE {'pk': 'a', 'pk': 'b'}", "Duplicate keys in tuple. Key: pk under root at 1:35:4", nil},
		{"UPDATE tbl SET x = x * 2 WHERE pk = 'a'", "Unsupported operator in Update Expression. Operator: *", nil},
		{"UPDATE tbl SET x = size(y) WHERE pk = 'a'", "The function is not allowed in an update expression; function: size", nil},
		{"UPDATE tbl SET x = set_add(y, <<1>>) WHERE pk = 'a'", "The first argument to SET_ADD must equal the assignment value at 1:20:7", nil},
		{"UPDATE tbl SET x = set_add(x, 1) WHERE pk = 'a'", "The second argument to SET_ADD must be a value with type SET at 1:28:1", nil},
		{"UPDATE tbl SET x = 1, x = 2 WHERE pk = 'a'", "Two document paths overlap with each other; must remove or rewrite one of these paths; path one: [x], path two: [x]", nil},
		{"UPDATE \"tbl\".\"idx\" SET x = 1 WHERE pk = 'a'", MsgNotOnIndex, nil},
		{"DELETE FROM tbl WHERE pk = 'a' RETURNING ALL NEW *", "Invalid returning clause: RETURNING ALL NEW *. Only RETURNING ALL OLD * is allowed in DELETE statements.", nil},
		{"EXISTS(SELECT * FROM tbl WHERE pk = 'a')", MsgExistsOutside, nil},
		{"x", "Unsupported operation: Id", nil},
		{"CREATE TABLE foo", "Unsupported operation: CreateTable", nil},
	} {
		_, err := analyze(t, c.stmt, c.params, false)
		if err == nil || err.Error() != c.want {
			t.Errorf("%s:\n got %v\nwant %s", c.stmt, err, c.want)
		}
	}
}

func TestAnalyzePlans(t *testing.T) {
	p, err := analyze(t, "SELECT a.b, l[1] FROM \"tbl\".\"idx\" WHERE pk = ? AND x > 1 ORDER BY sk DESC", []types.AV{types.S("k")}, false)
	if err != nil {
		t.Fatal(err)
	}
	if p.Table != "tbl" || p.Index != "idx" || len(p.Projection) != 2 || p.Projection[0].Key != "b" || p.Projection[1].Key != "l[1]" {
		t.Fatalf("plan %+v", p)
	}
	if len(p.OrderBy) != 1 || p.OrderBy[0].Name != "sk" || !p.OrderBy[0].Desc {
		t.Fatalf("order %+v", p.OrderBy)
	}
	p, err = analyze(t, "INSERT INTO tbl VALUE {'pk': 'a', 'n': -1.50, 'l': [1, 'x', null, true], 's': <<'b', 'a'>>, 'm': {'k': ?}}", nil, false)
	if err == nil {
		t.Fatalf("parameter inside a map: %+v", p.Item)
	}
	p, err = analyze(t, "INSERT INTO tbl VALUE {'pk': 'a', 'n': -1.50, 'l': [1, 'x', null, true], 's': <<'b', 'a'>>, 'p': ?}", []types.AV{types.Bool(true)}, false)
	if err != nil {
		t.Fatal(err)
	}
	want := types.Item{"pk": types.S("a"), "n": types.N("-1.5"), "l": types.L(types.N("1"), types.S("x"), types.Null(), types.Bool(true)),
		"s": types.SS("b", "a"), "p": types.Bool(true)}
	if !types.EqualItems(p.Item, want) {
		t.Fatalf("item %v, want %v", p.Item, want)
	}
	p, err = analyze(t, "UPDATE tbl SET a = a + 1, b = list_append(b, [1]), c = if_not_exists(c, 0) REMOVE d SET e = set_add(e, <<1>>) WHERE pk = 'a'", nil, false)
	if err != nil {
		t.Fatal(err)
	}
	kinds := []expr.ActionKind{expr.ActionSet, expr.ActionSet, expr.ActionSet, expr.ActionRemove, expr.ActionAdd}
	if len(p.Update.Actions) != len(kinds) {
		t.Fatalf("actions %+v", p.Update.Actions)
	}
	for i, k := range kinds {
		if p.Update.Actions[i].Kind != k {
			t.Errorf("action %d: %v, want %v", i, p.Update.Actions[i].Kind, k)
		}
	}
}

// values is a list of n distinct strings.
func values(n int) string {
	var b strings.Builder
	for i := range n {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "'v%04d'", i)
	}
	return b.String()
}

func TestPlanRead(t *testing.T) {
	ks := ReadKeys{Partition: "pk", Sort: "sk", PKind: types.KindS, SKind: types.KindN}
	for _, c := range []struct {
		where string
		scan  bool
		n     int
		err   string
	}{
		{"pk = 'a'", false, 1, ""},
		{"pk = 'a' AND sk > 1 AND x = 2", false, 1, ""},
		{"pk IN ['b', 'a'] AND sk = 1", false, 2, ""},
		{"pk = 'a' OR pk = 'b'", false, 2, ""},
		{"x = 1", true, 0, ""},
		{"pk = 'a' AND sk <> 1", true, 0, ""},
		{"pk = 'a' OR x = 1", true, 0, ""},
		{"pk = 1", false, 0, "Key attribute's data type should match its data type in table's schema: Key pk"},
		{"pk = 'a' AND sk = 'x'", false, 0, "Key attribute's data type should match its data type in table's schema: Key sk"},
		{"pk = 'a' AND sk = a", false, 0, "filter names sk"},
		{"pk IN [" + values(51) + "]", false, 0, MsgTooManyReads},
	} {
		p, err := analyze(t, "SELECT * FROM tbl WHERE "+c.where, nil, false)
		if err != nil {
			t.Fatal(err)
		}
		rp, err := PlanRead(p.Cond, ks, p.OrderBy, p.Folded)
		if err == nil && !rp.Scan && rp.Disjuncts[0].FilterKey != "" {
			err = errf("filter names %s", rp.Disjuncts[0].FilterKey)
		}
		switch {
		case c.err != "":
			if err == nil || err.Error() != c.err {
				t.Errorf("%s: %v, want %s", c.where, err, c.err)
			}
		case err != nil:
			t.Errorf("%s: %v", c.where, err)
		case rp.Scan != c.scan || len(rp.Disjuncts) != c.n:
			t.Errorf("%s: scan %v, %d reads", c.where, rp.Scan, len(rp.Disjuncts))
		}
	}
}

// TestPlanReadService replays the rules of Amazon DynamoDB that DynamoDB
// Local does not follow.
func TestPlanReadService(t *testing.T) {
	ks := ReadKeys{Partition: "pk", Sort: "sk", PKind: types.KindS, SKind: types.KindS}
	const byKey = "Must have WHERE clause in the statement when using ORDER BY clause."
	for _, c := range []struct{ tail, want string }{
		// Read order: partition, then low bound of the sort key condition.
		{"WHERE pk IN ['c', 'a', 'b']", "a b c"},
		{"WHERE pk = 'a' AND sk IN ['3', '1'] ORDER BY sk DESC", "a/3 a/1 desc"},
		{"WHERE pk = 'a' AND (sk > '5' OR sk = '1' OR sk < '1')", "a a/1 a"},
		{"WHERE pk IN ['a', 'b'] AND sk = '1' ORDER BY pk DESC, sk", "b/1 a/1"},
		{"WHERE pk = 'a' ORDER BY pk", "a desc"},
		{"WHERE pk IN ['a', 'b'] ORDER BY sk", MsgOrderByPartition},
		{"WHERE x = 1 ORDER BY sk", MsgOrderByHash},
		{"ORDER BY sk", byKey},
		// Overlap.
		{"WHERE pk IN ['a', 'a']", MsgOverlap},
		{"WHERE pk = 'a' OR pk = 'a' AND sk = '2'", MsgOverlap},
		{"WHERE pk = 'a' AND sk <= '2' OR pk = 'a' AND sk >= '2'", MsgOverlap},
		{"WHERE pk = 'a' AND sk < '2' OR pk = 'a' AND sk >= '2'", "a a"},
		{"WHERE pk = 'a' AND begins_with(sk, '2') OR pk = 'a' AND sk = '21'", MsgOverlap},
		{"WHERE pk = 'a' AND begins_with(sk, '2') OR pk = 'a' AND sk = '3'", "a a/3"},
		{"WHERE pk = 'a' AND (sk = '1' OR x = '2')", MsgOverlap},
		// What does not split an OR.
		{"WHERE pk = 'a' AND (x = sk OR y = 1)", "a[sk]"},
		{"WHERE pk = 'a' AND (x = 1 OR y = 1)", "a"},
		{"WHERE pk = 'a' OR x = 1", "scan"},
		// The same condition twice is one; two are a scan.
		{"WHERE pk = 'a' AND pk = 'a'", "a"},
		{"WHERE pk = 'a' AND pk = 'b'", "scan"},
		{"WHERE pk = 'a' AND sk > '1' AND sk < '3'", "scan"},
		// A key condition compared with a boolean still reads by key.
		{"WHERE pk = 'a' = false", "a"},
		{"WHERE (pk = 'a' AND sk = '1') <> true", "a/1"},
		{"WHERE pk = 'a' AND x = begins_with(sk, '1')", "a"},
		{"WHERE (pk IN ['a']) <> true", "scan"},
		{"WHERE pk IN [" + values(50) + "]", ""},
		{"WHERE pk IN [" + values(51) + "]", MsgTooManyReads},
		{"WHERE pk IN [" + values(50) + "] AND sk IN [" + values(50) + "]", MsgTooManyReads},
	} {
		p, err := analyze(t, "SELECT * FROM tbl "+c.tail, nil, false)
		if err != nil {
			t.Fatalf("%s: %v", c.tail, err)
		}
		rp, err := PlanRead(p.Cond, ks, p.OrderBy, p.Folded)
		got := ""
		switch {
		case err != nil:
			got = err.Error()
		case rp.Scan:
			got = "scan"
		case len(rp.Disjuncts) == 50:
		default:
			var l []string
			for _, d := range rp.Disjuncts {
				n := d.Key.PartitionValue.S
				if s := d.Key.Sort; s != nil && s.Op == expr.KeyEQ {
					n += "/" + s.Values[0].S
				}
				if d.FilterKey != "" {
					n += "[" + d.FilterKey + "]"
				}
				l = append(l, n)
			}
			if rp.Reverse {
				l = append(l, "desc")
			}
			got = strings.Join(l, " ")
		}
		if got != c.want {
			t.Errorf("%s:\n got %s\nwant %s", c.tail, got, c.want)
		}
	}
}

// TestPlanReadBound checks that a clause that multiplies into millions of
// reads is refused without listing them.
func TestPlanReadBound(t *testing.T) {
	ks := ReadKeys{Partition: "pk", Sort: "sk", PKind: types.KindS, SKind: types.KindS}
	where := "WHERE pk = 'a'" + strings.Repeat(" AND (sk = '1' OR sk = '2')", 60)
	p, err := analyze(t, "SELECT * FROM tbl "+where, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	_, _ = PlanRead(p.Cond, ks, nil, p.Folded)
	if d := time.Since(start); d > time.Second {
		t.Errorf("planned in %s", d)
	}
}

// TestServiceMessages pins refusals DynamoDB Local words or orders
// differently.
func TestServiceMessages(t *testing.T) {
	const wf = MsgSyntaxPrefix
	deep := strings.Repeat("[", 32) + "1" + strings.Repeat("]", 32)
	for _, c := range []struct{ stmt, want string }{
		{"UPDATE tbl SET a = nullif(1, m) WHERE pk = 'a'", "Unsupported token in expression: UNKNOWN at 1:20:6"},
		{"UPDATE tbl SET a = coalesce(m, 1) WHERE pk = 'a'", "Unsupported token in expression: UNKNOWN at 1:28:1"},
		{"UPDATE tbl SET a = size(upper(m)) WHERE pk = 'a'", "Unrecognized function: upper at 1:25:5"},
		{"UPDATE tbl SET a = if_not_exists(a, set_add(b, <<'x'>>)) WHERE pk = 'a'", "Unrecognized function: set_add at 1:37:7"},
		{"UPDATE tbl REMOVE a, b WHERE pk = 'a'", wf + "Unexpected token after expression"},
		{"INSERT INTO tbl.ix VALUE {'pk': 'a'}", MsgInsertPath + " at 1:13:3"},
		{"INSERT INTO \"\" VALUE {'pk': 'a'}", MsgTableNameRule},
		{"INSERT INTO tbl VALUE {'pk': 'a', 'x': " + deep + "}", MsgNestingShort + " under root" + strings.Repeat("[0]", 32)},
		{"SELECT * FROM tbl WHERE set = 1", wf + "Expected identifier for simple path"},
		{"SELECT * FROM tbl WHERE attribute_exists(distinct)", wf + "Unexpected keyword"},
		{"SELECT * FROM tbl WHERE exec = 1", wf + "Keyword = only expected at the top level in the query"},
		{"SELECT * FROM tbl WHERE attribute_exists(exec)", wf + "Expected RIGHT_PAREN"},
		{"SELECT exec FROM tbl", wf + "Expected FROM after SELECT list"},
		{"SELECT * FROM tbl WHERE m[k[EXEC(x)]] = 1", wf + "Expected RIGHT_BRACKET"},
		{"SELECT * FROM tbl WHERE pk = 'a' ORDER BY m[?]", MsgOrderByPath + " at 1:43:1"},
		{"SELECT * FROM tbl WHERE x = 1e2147483647", number.MsgUnderflow + " under root"},
		{"SELECT * FROM tbl WHERE x = 1e2147483645", number.MsgOverflow + " under root"},
		{"SELECT * FROM tbl WHERE x = 1e2147483648", wf},
	} {
		_, err := analyze(t, c.stmt, nil, false)
		if err == nil || err.Error() != c.want {
			t.Errorf("%s:\n got %v\nwant %s", c.stmt, err, c.want)
		}
	}
}

func TestWriteKey(t *testing.T) {
	ks := types.KeySchema{PartitionKey: "pk", PartitionKind: types.KindS, SortKey: "sk", SortKind: types.KindN}
	for _, c := range []struct{ where, err string }{
		{"pk = 'a' AND sk = 1 AND x = 2", ""},
		{"pk = 'a'", MsgMandatoryKey},
		{"pk = 'a' AND sk = 1 AND pk = 'b'", "Multiple conditions on same key pk. Only single item Update/Insert/Delete are supported"},
		{"pk = 1 AND sk = 'x'", "Key attribute's data type should match its data type in table's schema: Key sk"},
		{"pk.x = 'a' AND sk = 1", "Key attributes must be scalars; list random access '[]' and map lookup '.' are not allowed: Key pk"},
	} {
		p, err := analyze(t, "DELETE FROM tbl WHERE "+c.where, nil, false)
		if err != nil {
			t.Fatal(err)
		}
		_, _, err = WriteKey(p.Cond, ks, false, p.Folded)
		if (err == nil && c.err != "") || (err != nil && err.Error() != c.err) {
			t.Errorf("%s: %v, want %q", c.where, err, c.err)
		}
	}
}

func TestLexPositions(t *testing.T) {
	toks, err := lex("SELECT *\n  FROM \"t\" -- c\nWHERE a <> 'x''y'")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, tk := range toks {
		got = append(got, tk.text+"@"+tk.pos.String())
	}
	want := "SELECT@1:1:6 *@1:8:1 FROM@2:3:4 t@2:8:3 WHERE@3:1:5 a@3:7:1 <>@3:9:2 x'y@3:12:6 @3:18:0"
	if strings.Join(got, " ") != want {
		t.Fatalf("got  %s\nwant %s", strings.Join(got, " "), want)
	}
}
