package authz

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/sigv4"
)

type holder struct{ r Rights }

func (h holder) AccessRights() Rights { return h.r }

func request(op string, body []byte, r Rights) *protocol.Request {
	return &protocol.Request{Operation: op, Body: body, Authenticated: true, Principal: sigv4.Principal{Name: "t", Data: holder{r}}}
}

func on(actions, tables string) Rights {
	return Rights{Allow: []Rule{{Actions: strings.Split(actions, ","), Tables: strings.Split(tables, ",")}}}
}

const arn = "arn:aws:dynamodb:us-east-1:000000000000:table/"

// ignored are the members whose name looks like a resource and that select
// no table the request acts on.
var ignored = map[string]string{
	"ExclusiveStartBackupArn":       "position in a listing",
	"ExclusiveStartStreamArn":       "position in a listing",
	"ExclusiveStartTableName":       "position in a listing",
	"ExclusiveStartGlobalTableName": "position in a listing",
	"AutoScalingRoleArn":            "IAM role",
	"KinesisStreamArn":              "not a DynamoDB resource",
	"CloudWatchLogGroupArn":         "not a DynamoDB resource",
}

// TestEveryResourceMemberIsChecked builds, for every operation of the API
// and every member of its input that can name a table, a request naming
// "victim" there and "mine" everywhere else, and checks that a key allowed
// everything on "mine" is refused. An API member added later that names a
// table fails here until resources reads it.
func TestEveryResourceMemberIsChecked(t *testing.T) {
	mine := on("*", "mine")
	total := 0
	for _, op := range api.Operations() {
		n := countMembers(reflect.TypeOf(op.NewInput()).Elem(), 0)
		total += n
		for i := range n {
			in := op.NewInput()
			f := &filler{victim: i}
			f.fill(reflect.ValueOf(in).Elem(), 0)
			body, err := json.Marshal(in)
			if err != nil {
				t.Fatal(err)
			}
			if err := Authorize(request(op.Name, body, mine)); !protocol.IsError(err, "AccessDeniedException") {
				t.Errorf("%s, member %s: a request on another table is not refused (%v)\n%s", op.Name, f.path, err, body)
			}
		}
		if n > 0 {
			in := op.NewInput()
			(&filler{victim: -1}).fill(reflect.ValueOf(in).Elem(), 0)
			body, _ := json.Marshal(in)
			if err := Authorize(request(op.Name, body, mine)); err != nil {
				t.Errorf("%s on the key's own table: %v\n%s", op.Name, err, body)
			}
		}
	}
	if total < 60 {
		t.Errorf("only %d resource members found in the API: the walk is broken", total)
	}
}

// filler sets every resource member of a request; the victim-th one names
// "victim", the others "mine".
type filler struct {
	victim, n int
	path      string
}

func (f *filler) next(path string) string {
	name := "mine"
	if f.n == f.victim {
		name, f.path = "victim", path
	}
	f.n++
	return name
}

func isResource(name string) bool {
	if ignored[name] != "" {
		return false
	}
	return strings.HasSuffix(name, "TableName") || strings.HasSuffix(name, "Arn") || strings.HasSuffix(name, "ARN") || name == "Statement" || name == "ShardIterator"
}

func value(member, table string) string {
	switch {
	case member == "Statement":
		return `SELECT * FROM "` + table + `"`
	case member == "ShardIterator":
		return arn + table + "/stream/2026-12-23T00:00:00.000|1|AAAA"
	case strings.HasSuffix(member, "Arn"), strings.HasSuffix(member, "ARN"):
		return arn + table
	}
	return table
}

func (f *filler) fill(v reflect.Value, depth int) {
	if depth > 6 || v.Type().PkgPath() != reflect.TypeOf(api.GetItemInput{}).PkgPath() {
		return
	}
	for i := range v.NumField() {
		sf, fv := v.Type().Field(i), v.Field(i)
		switch {
		case sf.Name == "RequestItems":
			m := reflect.MakeMap(fv.Type())
			m.SetMapIndex(reflect.ValueOf(f.next(sf.Name)).Convert(fv.Type().Key()), reflect.Zero(fv.Type().Elem()))
			fv.Set(m)
		case fv.Kind() == reflect.Pointer && fv.Type().Elem().Kind() == reflect.String && isResource(sf.Name):
			p := reflect.New(fv.Type().Elem())
			p.Elem().SetString(value(sf.Name, f.next(sf.Name)))
			fv.Set(p)
		case !hasMembers(sf.Type, depth+1):
		case fv.Kind() == reflect.Pointer:
			fv.Set(reflect.New(fv.Type().Elem()))
			f.fill(fv.Elem(), depth+1)
		case fv.Kind() == reflect.Slice:
			e := reflect.New(fv.Type().Elem()).Elem()
			if e.Kind() == reflect.Pointer {
				e.Set(reflect.New(e.Type().Elem()))
				f.fill(e.Elem(), depth+1)
			} else {
				f.fill(e, depth+1)
			}
			fv.Set(reflect.Append(reflect.MakeSlice(fv.Type(), 0, 1), e))
		case fv.Kind() == reflect.Struct:
			f.fill(fv, depth+1)
		}
	}
}

func hasMembers(t reflect.Type, depth int) bool { return countMembers(t, depth) > 0 }

func countMembers(t reflect.Type, depth int) int {
	for t.Kind() == reflect.Pointer || t.Kind() == reflect.Slice {
		t = t.Elem()
	}
	if depth > 6 || t.Kind() != reflect.Struct || t.PkgPath() != reflect.TypeOf(api.GetItemInput{}).PkgPath() {
		return 0
	}
	n := 0
	for i := range t.NumField() {
		sf := t.Field(i)
		switch {
		case sf.Name == "RequestItems":
			n++
		case sf.Type.Kind() == reflect.Pointer && sf.Type.Elem().Kind() == reflect.String && isResource(sf.Name):
			n++
		default:
			n += countMembers(sf.Type, depth+1)
		}
	}
	return n
}

func TestNeeds(t *testing.T) {
	for _, c := range []struct{ op, body, want string }{
		{"GetItem", `{"TableName":"a"}`, "[{GetItem a}]"},
		{"GetItem", `{"TableName":"` + arn + `a"}`, "[{GetItem a}]"},
		{"GetItem", `{}`, "[{GetItem }]"},
		{"GetItem", `{"TableName":null}`, "[{GetItem }]"},
		{"ListTables", `{}`, "[{ListTables }]"},
		{"TransactWriteItems", `{"TransactItems":[{"Put":{"TableName":"a"}},{"Delete":{"TableName":"b"}},{"ConditionCheck":{"TableName":"c"}},{"Update":{"TableName":"a"}}]}`,
			"[{PutItem a} {DeleteItem b} {ConditionCheckItem c} {UpdateItem a}]"},
		{"TransactGetItems", `{"TransactItems":[{"Get":{"TableName":"a"}}]}`, "[{GetItem a}]"},
		{"ExecuteStatement", `{"Statement":"SELECT * FROM \"a\".\"ix\""}`, "[{PartiQLSelect a}]"},
		{"ExecuteStatement", `{"Statement":"nonsense"}`, "[{PartiQL }]"},
		{"BatchExecuteStatement", `{"Statements":[{"Statement":"DELETE FROM \"a\" WHERE pk='1'"},{"Statement":"INSERT INTO \"b\" VALUE {'pk':'1'}"},{"Statement":"UPDATE \"c\" SET x=1 WHERE pk='1'"}]}`,
			"[{PartiQLDelete a} {PartiQLInsert b} {PartiQLUpdate c}]"},
		{"RestoreTableFromBackup", `{"BackupArn":"` + arn + `a/backup/01234567890123-abcdefgh","TargetTableName":"b"}`,
			"[{RestoreTableFromBackup b} {RestoreTableFromBackup a}]"},
		{"GetRecords", `{"ShardIterator":"` + arn + `a/stream/2026-12-23T00:00:00.000|1|AAAA"}`, "[{GetRecords a}]"},
		// ARNs two parsers could read differently name no table.
		{"DescribeExport", `{"ExportArn":"` + arn + `mine/x:table/victim/export/1"}`, "[{DescribeExport }]"},
		{"DescribeBackup", `{"BackupArn":"` + arn + `mine/backup/x/backup/01"}`, "[{DescribeBackup }]"},
		{"GetItem", `{"TableName":"arn:aws:s3:::table/mine"}`, "[{GetItem }]"},
	} {
		got, err := Needs(c.op, []byte(c.body))
		if err != nil || fmt.Sprint(got) != c.want {
			t.Errorf("%s %s: %v, %v, want %s", c.op, c.body, got, err, c.want)
		}
	}
}

// TestSameTableAsTheHandler checks the bodies on which two JSON decoders
// disagree: the table authorized must be the one the handler's own input
// struct holds.
func TestSameTableAsTheHandler(t *testing.T) {
	for _, body := range []string{
		`{"TableName":"mine","TableName":"victim"}`,
		`{"TableName":"victim","TableName":"mine"}`,
		`{"TableName":"mine","tablename":"victim"}`,
		`{"tablename":"victim"}`,
		`{"TableName":"mine","TableName":null}`,
		`{"TableName":"vict\u0069m"}`,
	} {
		in := new(api.GetItemInput)
		if err := protocol.Unmarshal([]byte(body), in); err != nil {
			continue
		}
		want := ""
		if in.TableName != nil {
			want = *in.TableName
		}
		got, err := Needs("GetItem", []byte(body))
		if err != nil || len(got) != 1 || got[0].Table != want {
			t.Errorf("%s: authorized %v (%v), the handler reads %q", body, got, err, want)
		}
	}
}

func TestAuthorize(t *testing.T) {
	get := []byte(`{"TableName":"orders-eu"}`)
	for _, c := range []struct {
		name, op string
		body     []byte
		r        Rights
		allowed  bool
	}{
		{"admin", "DeleteTable", get, Admin(), true},
		{"no rights", "GetItem", get, Rights{}, false},
		{"read group", "Query", get, on("@read", "orders-*"), true},
		{"read group does not write", "PutItem", get, on("@read", "orders-*"), false},
		{"read group does not export", "ExportTableToPointInTime", []byte(`{"TableArn":"` + arn + `orders-eu"}`), on("@read", "*"), false},
		{"write group does not delete the table", "DeleteTable", get, on("@write", "*"), false},
		{"other table", "GetItem", get, on("*", "users"), false},
		{"prefix is not the name", "GetItem", []byte(`{"TableName":"orders"}`), on("*", "orders-*"), false},
		{"list needs every table", "ListTables", []byte(`{}`), on("*", "orders-*"), false},
		{"list", "ListTables", []byte(`{}`), on("ListTables", "*"), true},
		{"endpoints", "DescribeEndpoints", []byte(`{}`), Rights{}, true},
		{"batch with one foreign table", "BatchGetItem", []byte(`{"RequestItems":{"orders-eu":{},"users":{}}}`), on("*", "orders-*"), false},
		{"actions and tables of two rules do not mix", "PutItem", get,
			Rights{Allow: []Rule{{[]string{"PutItem"}, []string{"users"}}, {[]string{"GetItem"}, []string{"orders-eu"}}}}, false},
	} {
		err := Authorize(request(c.op, c.body, c.r))
		if c.allowed && err != nil || !c.allowed && !protocol.IsError(err, "AccessDeniedException") {
			t.Errorf("%s: %v, allowed should be %v", c.name, err, c.allowed)
		}
	}
	// An identity of an unknown kind is refused, no identity passes.
	req := request("GetItem", get, Rights{})
	req.Principal.Data = "?"
	if err := Authorize(req); !protocol.IsError(err, "AccessDeniedException") {
		t.Errorf("unknown identity: %v", err)
	}
	req.Authenticated = false
	if err := Authorize(req); err != nil {
		t.Errorf("no authentication: %v", err)
	}
}

func TestParse(t *testing.T) {
	for s, ok := range map[string]bool{
		"@read:orders,orders-*": true, "*:*": true, "PutItem,Describe*:a": true, "@read, PutItem:a": true,
		"getitem:a": false, "@none:a": false, "GetItem": false, "GetItem:": false, ":a": false, "GetItem:a*b": false, "Nope*:a": false,
	} {
		if _, err := ParseRule(s); (err == nil) != ok {
			t.Errorf("ParseRule(%q): %v, want ok %v", s, err, ok)
		}
	}
	for g, as := range Groups {
		for _, a := range as {
			if !knownAction(a) {
				t.Errorf("group %s: unknown action %s", g, a)
			}
		}
	}
	if r, err := ParseRights(nil); err != nil || r.Allows("GetItem", "a") {
		t.Errorf("no stored rights: %v, %v", r, err)
	}
	if r, err := ParseRights([]byte(`{"allow":[{"actions":["*"],"tables":["a*b"]}]}`)); err == nil || r.Allows("GetItem", "a") {
		t.Errorf("invalid rights must allow nothing: %v, %v", r, err)
	}
}
