package authz

import (
	"encoding/json"
	"regexp"
	"slices"
	"strings"
	"sync"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/partiql"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Holder is what a sigv4.Principal's Data implements when its key has
// rights (catalog.Credential).
type Holder interface{ AccessRights() Rights }

// Need is one thing a request does: an action on a table ("" when the
// request names no table, or one that cannot be read).
type Need struct{ Action, Table string }

// resources are the members of the request bodies that name a table. One
// struct serves every operation: protocol.Unmarshal, the decoder of the
// handlers, reads the same bytes here and there, so both see the same
// table whatever the body does (repeated members, case, null). A member
// an operation does not have can only add a need.
// TestEveryResourceMemberIsChecked fails when the API model gains a member
// this struct lacks.
type resources struct {
	TableName       *string `json:"TableName"`
	GlobalTableName *string `json:"GlobalTableName"`
	TargetTableName *string `json:"TargetTableName"`
	SourceTableName *string `json:"SourceTableName"`

	TableArn       *string `json:"TableArn"`
	SourceTableArn *string `json:"SourceTableArn"`
	BackupArn      *string `json:"BackupArn"`
	ExportArn      *string `json:"ExportArn"`
	ImportArn      *string `json:"ImportArn"`
	ResourceArn    *string `json:"ResourceArn"`
	StreamArn      *string `json:"StreamArn"`

	GlobalTableSourceArn *string `json:"GlobalTableSourceArn"`

	ShardIterator *string `json:"ShardIterator"`

	TableCreationParameters *named                     `json:"TableCreationParameters"`
	RequestItems            map[string]json.RawMessage `json:"RequestItems"`
	TransactItems           []transactItem             `json:"TransactItems"`
	Statement               *string                    `json:"Statement"`
	Statements              []statement                `json:"Statements"`
	TransactStatements      []statement                `json:"TransactStatements"`
}

type named struct {
	TableName *string `json:"TableName"`
}

type transactItem struct {
	ConditionCheck *named `json:"ConditionCheck"`
	Put            *named `json:"Put"`
	Update         *named `json:"Update"`
	Delete         *named `json:"Delete"`
	Get            *named `json:"Get"`
}

type statement struct {
	Statement *string `json:"Statement"`
}

// Needs lists what a request does. An error is a body the operation's
// handler refuses too (a malformed member).
func Needs(op string, body []byte) ([]Need, error) {
	var in resources
	if err := protocol.Unmarshal(body, &in); err != nil {
		return nil, err
	}
	var out []Need
	add := func(action, table string) {
		if n := (Need{action, table}); !slices.Contains(out, n) {
			out = append(out, n)
		}
	}
	name := func(action string, s *string) {
		if s != nil {
			add(action, tableOf(*s))
		}
	}
	for _, s := range []*string{in.TableName, in.GlobalTableName, in.TargetTableName, in.SourceTableName} {
		name(op, s)
	}
	for _, s := range []*string{in.TableArn, in.SourceTableArn, in.BackupArn, in.ExportArn, in.ImportArn, in.ResourceArn, in.StreamArn, in.GlobalTableSourceArn} {
		if s != nil {
			add(op, tableOfARN(*s))
		}
	}
	if in.ShardIterator != nil { // "<stream ARN>|1|<position>", the ARN under the iterator's MAC
		arn, _, _ := strings.Cut(*in.ShardIterator, "|")
		add(op, tableOfARN(arn))
	}
	if in.TableCreationParameters != nil {
		name(op, in.TableCreationParameters.TableName)
	}
	for t := range in.RequestItems {
		add(op, tableOf(t))
	}
	for _, it := range in.TransactItems {
		for _, m := range []struct {
			action string
			n      *named
		}{{"ConditionCheckItem", it.ConditionCheck}, {"PutItem", it.Put}, {"UpdateItem", it.Update}, {"DeleteItem", it.Delete}, {"GetItem", it.Get}} {
			if m.n != nil {
				name(m.action, m.n.TableName)
			}
		}
	}
	stmt := func(s *string) {
		if s == nil {
			return
		}
		ref, kind, ok := partiql.StatementTarget(*s)
		if !ok {
			add("PartiQL", "") // the handler refuses it, or it is not understood here
			return
		}
		add(statementAction(kind), tableOf(ref.Table))
	}
	stmt(in.Statement)
	for _, s := range slices.Concat(in.Statements, in.TransactStatements) {
		stmt(s.Statement)
	}
	if len(out) == 0 {
		add(op, "")
	}
	return out, nil
}

func statementAction(k partiql.StmtKind) string {
	switch k {
	case partiql.StmtInsert:
		return "PartiQLInsert"
	case partiql.StmtUpdate:
		return "PartiQLUpdate"
	case partiql.StmtDelete:
		return "PartiQLDelete"
	case partiql.StmtSelect, partiql.StmtExists:
		return "PartiQLSelect"
	}
	return "PartiQL"
}

// Authorize refuses req with AccessDeniedException unless the rights of
// its key allow all it does. A request without a verified identity (-auth
// none) or whose identity has no rights attached (-auth signed) passes:
// those modes accept anyone.
func Authorize(req *protocol.Request) error {
	if !req.Authenticated || req.Principal.Data == nil {
		return nil
	}
	h, ok := req.Principal.Data.(Holder)
	if !ok {
		return protocol.NewAccessDeniedException("")
	}
	r := h.AccessRights()
	if r.Full() || req.Operation == "DescribeEndpoints" {
		return nil
	}
	needs, err := Needs(req.Operation, req.Body)
	if err != nil {
		return err
	}
	for _, n := range needs {
		if !r.Allows(n.Action, n.Table) {
			res := n.Table
			if res == "" {
				res = "*"
			}
			return protocol.NewAccessDeniedException("User: " + req.Principal.Name + " is not authorized to perform: dynamodb:" + n.Action + " on resource: table/" + res)
		}
	}
	return nil
}

// Tables lists the tables a request names (audit log); nil when it cannot
// be read.
func Tables(req *protocol.Request) []string {
	needs, err := Needs(req.Operation, req.Body)
	if err != nil {
		return nil
	}
	var out []string
	for _, n := range needs {
		if n.Table != "" && !slices.Contains(out, n.Table) {
			out = append(out, n.Table)
		}
	}
	slices.Sort(out)
	return out
}

var namePattern = regexp.MustCompile(`^[a-zA-Z0-9_.-]{1,255}$`)

func tableOf(s string) string {
	if strings.HasPrefix(s, "arn:") {
		return tableOfARN(s)
	}
	if !namePattern.MatchString(s) {
		return ""
	}
	return s
}

// tableOfARN is strict: the services parse ARNs in several ways (some from
// the right), so an ARN that two parsers could read differently names no
// table here, and only a rule on every table allows it.
func tableOfARN(arn string) string {
	f := strings.SplitN(arn, ":", 6)
	if len(f) != 6 || f[0] != "arn" || f[2] != "dynamodb" {
		return ""
	}
	res, ok := strings.CutPrefix(f[5], "table/")
	if !ok {
		return ""
	}
	name, rest, _ := strings.Cut(res, "/")
	if !namePattern.MatchString(name) || strings.Contains(rest, "table/") || strings.Count(rest, "/") > 1 {
		return ""
	}
	return name
}

var actions = sync.OnceValue(func() []string {
	out := []string{"ConditionCheckItem", "PartiQLSelect", "PartiQLInsert", "PartiQLUpdate", "PartiQLDelete"}
	for _, o := range api.Operations() {
		out = append(out, o.Name)
	}
	return out
})

// knownAction reports whether an action pattern matches something.
func knownAction(p string) bool {
	return slices.ContainsFunc(actions(), func(a string) bool { return match(p, a) })
}
