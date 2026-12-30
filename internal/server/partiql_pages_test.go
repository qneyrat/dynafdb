package server_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/server"
)

// selectPages reads a SELECT to its end and returns the sort key (or, with
// no sort key, the partition key) of the items of each page; a refusal ends
// the list.
func selectPages(t *testing.T, url, key, stmt string, limit int) []string {
	t.Helper()
	var pages []string
	body := map[string]any{"Statement": stmt}
	if limit > 0 {
		body["Limit"] = limit
	}
	for range 60 {
		raw, _ := json.Marshal(body)
		st, out := post(t, url, "ExecuteStatement", raw)
		if st != 200 {
			msg, _ := out["message"].(string)
			if msg == "" {
				msg, _ = out["Message"].(string)
			}
			return append(pages, "! "+msg)
		}
		var ks []string
		for _, it := range out["Items"].([]any) {
			ks = append(ks, it.(map[string]any)[key].(map[string]any)["S"].(string))
		}
		pages = append(pages, strings.Join(ks, " "))
		last, _ := out["LastEvaluatedKey"].(map[string]any)
		if full := limit > 0 && len(ks) == limit; full != (last != nil) {
			t.Errorf("%s: page %q, LastEvaluatedKey %v", stmt, pages[len(pages)-1], last)
		} else if full && last[key].(map[string]any)["S"] != ks[len(ks)-1] {
			t.Errorf("%s: page %q, LastEvaluatedKey %v", stmt, pages[len(pages)-1], last)
		}
		next, ok := out["NextToken"]
		if !ok {
			return pages
		}
		body["NextToken"] = next
	}
	t.Fatalf("%s: no end", stmt)
	return nil
}

func TestPartiQLPages(t *testing.T) {
	url := newEnv(t, server.AuthNone).url
	do := func(op, body string) map[string]any {
		t.Helper()
		st, out := post(t, url, op, []byte(body))
		if st != 200 {
			t.Fatalf("%s: %v", op, out)
		}
		return out
	}
	do("CreateTable", `{"TableName":"pages","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],
		"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST"}`)
	do("CreateTable", `{"TableName":"parts","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"}],
		"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"RANGE"}],"BillingMode":"PAY_PER_REQUEST"}`)
	var in []string
	for i := range 21 {
		in = append(in, fmt.Sprintf("'k%02d'", i))
		do("PutItem", fmt.Sprintf(`{"TableName":"pages","Item":{"pk":{"S":"k%02d"}}}`, i))
	}
	for _, k := range []string{"a1", "a2", "a3", "b1", "b2", "b3"} {
		do("PutItem", fmt.Sprintf(`{"TableName":"parts","Item":{"pk":{"S":%q},"sk":{"S":%q}}}`, k[:1], k))
	}
	const tooLong = "! One or more parameter values were invalid: Size of hashkey has exceeded the maximum size limit of2048 bytes"
	long := "'" + strings.Repeat("a", 2049) + "'"
	for _, c := range []struct {
		key, stmt string
		limit     int
		want      []string
	}{
		// At most ten reads a page; the pages after the first take those
		// left by read number modulo 16.
		{"pk", "SELECT * FROM pages WHERE pk IN [" + strings.Join(in, ",") + "]", 0, []string{
			"k00 k01 k02 k03 k04 k05 k06 k07 k08 k09", "k16 k17 k18 k19 k20 k10 k11 k12 k13 k14", "k15"}},
		// A missing item takes its part of the Limit.
		{"pk", "SELECT * FROM pages WHERE pk IN ['k02','k01','x','k03']", 2, []string{"k01 k02", "k03"}},
		// A key value past its size limit fails only when no other read is left.
		{"pk", "SELECT * FROM pages WHERE pk IN ['k01'," + long + "]", 0, []string{"k01", tooLong}},
		{"pk", "SELECT * FROM pages WHERE pk = " + long, 0, []string{tooLong}},
		// Partitions share the Limit.
		{"sk", "SELECT * FROM parts WHERE pk IN ['b','a']", 2, []string{"a1 a2", "a3 b1", "b2 b3", ""}},
		{"sk", "SELECT * FROM parts WHERE pk IN ['b','a'] ORDER BY pk DESC, sk DESC", 4, []string{"b3 b2 b1 a3", "a2 a1"}},
		{"sk", "SELECT * FROM parts WHERE pk = 'a' ORDER BY pk", 0, []string{"a3 a2 a1"}},
	} {
		got := selectPages(t, url, c.key, c.stmt, c.limit)
		if strings.Join(got, "|") != strings.Join(c.want, "|") {
			t.Errorf("%.80s:\n got %q\nwant %q", c.stmt, got, c.want)
		}
	}
	// A NextToken belongs to its statement and parameters.
	out := do("ExecuteStatement", `{"Statement":"SELECT * FROM parts WHERE pk = ?","Parameters":[{"S":"a"}],"Limit":1}`)
	for _, c := range []struct{ body, want string }{
		{`{"Statement":"SELECT * FROM parts WHERE pk = ?","Parameters":[{"S":"b"}],"Limit":1,"NextToken":%q}`, "NextToken does not match request"},
		{`{"Statement":"SELECT * FROM parts WHERE 'a' = pk","Limit":1,"NextToken":%q}`, "NextToken does not match request"},
	} {
		st, res := post(t, url, "ExecuteStatement", fmt.Appendf(nil, c.body, out["NextToken"]))
		if st != 400 || res["message"] != c.want && res["Message"] != c.want {
			t.Errorf("%s: %d %v", c.body, st, res)
		}
	}
	if st, res := post(t, url, "ExecuteStatement", []byte(`{"Statement":"SELECT * FROM parts","NextToken":"eyJ2ZXJzaW9uIjoiVjEifQ=="}`)); st != 400 {
		t.Errorf("a token of another version: %d %v", st, res)
	}
}
