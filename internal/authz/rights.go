// Package authz decides what an access key may do (docs/ops.md,
// "Autorisation"). A key holds Rights: a list of rules, each allowing
// actions on tables. Anything no rule allows is refused; there is no deny
// rule, no condition and no resource policy.
//
// Actions are the names IAM uses for DynamoDB, without "dynamodb:". They
// are the operation names, except where IAM checks what an operation does:
//
//   - TransactWriteItems needs PutItem, UpdateItem, DeleteItem or
//     ConditionCheckItem for each member, TransactGetItems needs GetItem;
//   - a PartiQL statement needs PartiQLSelect, PartiQLInsert,
//     PartiQLUpdate or PartiQLDelete.
//
// A rule on a table covers its indexes, stream, backups, exports and
// imports. An operation that names no table (ListTables, or ListBackups
// without TableName) needs a rule on every table ("*"), as in IAM.
// DescribeEndpoints is always allowed (SDK endpoint discovery).
package authz

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// Rule allows Actions on Tables. An entry is an exact name or a prefix
// followed by '*'; an action may also be a group (Groups).
type Rule struct {
	Actions []string `json:"actions"`
	Tables  []string `json:"tables"`
}

// Rights are the rules of an access key. The zero value allows nothing.
type Rights struct {
	Allow []Rule `json:"allow"`
}

// Admin allows everything.
func Admin() Rights {
	return Rights{Allow: []Rule{{Actions: []string{"*"}, Tables: []string{"*"}}}}
}

// Groups are the action groups a rule may name.
var Groups = map[string][]string{
	"@read": {"GetItem", "BatchGetItem", "Query", "Scan", "PartiQLSelect", "DescribeTable", "DescribeTimeToLive",
		"ListTagsOfResource"},
	"@write":  {"PutItem", "UpdateItem", "DeleteItem", "BatchWriteItem", "ConditionCheckItem", "PartiQLInsert", "PartiQLUpdate", "PartiQLDelete"},
	"@stream": {"ListStreams", "DescribeStream", "GetShardIterator", "GetRecords"},
}

var (
	actionPattern = regexp.MustCompile(`^([A-Za-z]+\*?|\*)$`)
	tablePattern  = regexp.MustCompile(`^([a-zA-Z0-9_.-]+\*?|\*)$`)
)

// Validate reports a rule that could never match or that is misspelled.
func (r Rights) Validate() error {
	for _, ru := range r.Allow {
		if len(ru.Actions) == 0 || len(ru.Tables) == 0 {
			return errors.New("authz: a rule needs actions and tables")
		}
		for _, a := range ru.Actions {
			if strings.HasPrefix(a, "@") {
				if Groups[a] == nil {
					return fmt.Errorf("authz: unknown action group %q", a)
				}
			} else if !actionPattern.MatchString(a) || !knownAction(a) {
				return fmt.Errorf("authz: unknown action %q", a)
			}
		}
		for _, t := range ru.Tables {
			if !tablePattern.MatchString(t) {
				return fmt.Errorf("authz: bad table pattern %q (a name, or a prefix and *)", t)
			}
		}
	}
	return nil
}

// ParseRights decodes and validates stored rights. Nothing stored (a key
// written before rights existed) allows nothing.
func ParseRights(raw json.RawMessage) (Rights, error) {
	var r Rights
	if len(raw) == 0 {
		return r, nil
	}
	if err := json.Unmarshal(raw, &r); err != nil {
		return Rights{}, fmt.Errorf("authz: rights: %w", err)
	}
	if err := r.Validate(); err != nil {
		return Rights{}, err
	}
	return r, nil
}

// ParseRule reads the command-line form of a rule: actions, ':', tables,
// each a comma-separated list ("@read,PutItem:orders,orders-*").
func ParseRule(s string) (Rule, error) {
	a, t, ok := strings.Cut(s, ":")
	if !ok {
		return Rule{}, fmt.Errorf("authz: rule %q: want actions:tables", s)
	}
	r := Rule{Actions: split(a), Tables: split(t)}
	return r, Rights{Allow: []Rule{r}}.Validate()
}

func split(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// Full reports whether everything is allowed.
func (r Rights) Full() bool {
	return slices.ContainsFunc(r.Allow, func(ru Rule) bool {
		return slices.Contains(ru.Actions, "*") && slices.Contains(ru.Tables, "*")
	})
}

// Allows reports whether action is allowed on table; table is "" when the
// request names none, or one that cannot be read: only "*" matches it.
func (r Rights) Allows(action, table string) bool {
	return slices.ContainsFunc(r.Allow, func(ru Rule) bool {
		return slices.ContainsFunc(ru.Actions, func(p string) bool {
			if strings.HasPrefix(p, "@") {
				return slices.Contains(Groups[p], action)
			}
			return match(p, action)
		}) && slices.ContainsFunc(ru.Tables, func(p string) bool { return p == "*" || table != "" && match(p, table) })
	})
}

func (r Rights) String() string {
	parts := make([]string, len(r.Allow))
	for i, ru := range r.Allow {
		parts[i] = strings.Join(ru.Actions, ",") + ":" + strings.Join(ru.Tables, ",")
	}
	return strings.Join(parts, " ")
}

func match(pattern, s string) bool {
	if p, ok := strings.CutSuffix(pattern, "*"); ok {
		return strings.HasPrefix(s, p)
	}
	return pattern == s
}
