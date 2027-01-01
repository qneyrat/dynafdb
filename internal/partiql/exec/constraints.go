package exec

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/javamap"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// The request model's constraints on the fields of a PartiQL request,
// checked before any statement is read and reported together in one
// ValidationException ("1 validation error detected: <part>", "N validation
// errors detected: <part>; <part>", at most ten parts), in the order the
// service walks the request (ExtendDB suite, measured on Amazon DynamoDB; not
// verified by us: DynamoDB Local reports one constraint at a time with other
// texts).
const (
	consTooShort   = "Member must have length greater than or equal to 1"
	consAtLeastOne = "Member must have value greater than or equal to 1"
	consOnFailure  = "Member must satisfy enum value set: [ALL_OLD, NONE]"
	consCapacity   = "Member must satisfy enum value set: [INDEXES, TOTAL, NONE]"
	maxNextToken   = 32768
	maxConsParts   = 10
)

type constraints []string

func (c *constraints) add(value, path, constraint string) {
	*c = append(*c, "Value '"+value+"' at '"+path+"' failed to satisfy constraint: "+constraint)
}

func (c *constraints) null(path string) {
	*c = append(*c, "Value null at '"+path+"' failed to satisfy constraint: Member must not be null")
}

func (c constraints) err() error {
	if len(c) == 0 {
		return nil
	}
	if len(c) > maxConsParts {
		c = c[:maxConsParts]
	}
	if len(c) == 1 {
		return validation("1 validation error detected: " + c[0])
	}
	return validation(strconv.Itoa(len(c)) + " validation errors detected: " + strings.Join(c, "; "))
}

func (c *constraints) statement(s *string, path string) {
	switch {
	case s == nil:
		c.null(path)
	case *s == "":
		c.add("", path, consTooShort)
	case utf8.RuneCountInString(*s) > MaxStatementLength:
		c.add(*s, path, "Member must have length less than or equal to "+strconv.Itoa(MaxStatementLength))
	}
}

func (c *constraints) parameters(p []types.AV, path string) {
	if p != nil && len(p) == 0 {
		c.add("[]", path, consTooShort)
	}
}

func (c *constraints) onFailure(v *api.ReturnValuesOnConditionCheckFailure, path string) {
	if v != nil && *v != "ALL_OLD" && *v != "NONE" {
		c.add(string(*v), path, consOnFailure)
	}
}

func (c *constraints) capacity(v *api.ReturnConsumedCapacity) {
	if v != nil && *v != "INDEXES" && *v != "TOTAL" && *v != "NONE" {
		c.add(string(*v), "returnConsumedCapacity", consCapacity)
	}
}

func (c *constraints) clientToken(t *string) {
	switch {
	case t == nil:
	case *t == "":
		c.add("", "clientRequestToken", consTooShort)
	case utf8.RuneCountInString(*t) > 36:
		c.add(*t, "clientRequestToken", "Member must have length less than or equal to 36")
	}
}

// statementConstraints checks an ExecuteStatement request.
func statementConstraints(in *api.ExecuteStatementInput) error {
	var c constraints
	c.onFailure(in.ReturnValuesOnConditionCheckFailure, "returnValuesOnConditionCheckFailure")
	if t := in.NextToken; t != nil {
		switch {
		case *t == "":
			c.add("", "nextToken", consTooShort)
		case utf8.RuneCountInString(*t) > maxNextToken:
			c.add(*t, "nextToken", "Member must have length less than or equal to "+strconv.Itoa(maxNextToken))
		}
	}
	if in.Limit != nil && *in.Limit < 1 {
		c.add(strconv.Itoa(int(*in.Limit)), "limit", consAtLeastOne)
	}
	c.statement(in.Statement, "statement")
	c.capacity(in.ReturnConsumedCapacity)
	c.parameters(in.Parameters, "parameters")
	return c.err()
}

// batchConstraints checks a BatchExecuteStatement request.
func batchConstraints(in *api.BatchExecuteStatementInput, body []byte) error {
	var c constraints
	c.capacity(in.ReturnConsumedCapacity)
	switch {
	case in.Statements == nil:
		c.null("statements")
	case len(in.Statements) == 0:
		c.add("[]", "statements", consTooShort)
	case len(in.Statements) > MaxBatch:
		members := make([]string, len(in.Statements))
		body := bodyList(body, "Statements")
		for i, s := range in.Statements {
			members[i] = "BatchStatementRequest(statement=" + echoString(s.Statement) + ", parameters=" + echoParams(s.Parameters, bodyParams(body, i)) +
				", consistentRead=" + echoBool(s.ConsistentRead) + ", returnValuesOnConditionCheckFailure=" + echoOnFailure(s.ReturnValuesOnConditionCheckFailure) + ")"
		}
		c.add("["+strings.Join(members, ", ")+"]", "statements", "Member must have length less than or equal to "+strconv.Itoa(MaxBatch))
	}
	for i, s := range in.Statements {
		p := "statements." + strconv.Itoa(i+1) + ".member."
		c.onFailure(s.ReturnValuesOnConditionCheckFailure, p+"returnValuesOnConditionCheckFailure")
		c.statement(s.Statement, p+"statement")
		c.parameters(s.Parameters, p+"parameters")
	}
	return c.err()
}

// transactionConstraints checks an ExecuteTransaction request.
func transactionConstraints(in *api.ExecuteTransactionInput, body []byte) error {
	var c constraints
	c.clientToken(in.ClientRequestToken)
	switch {
	case in.TransactStatements == nil:
		c.null("transactStatements")
	case len(in.TransactStatements) == 0:
		c.add("[]", "transactStatements", consTooShort)
	case len(in.TransactStatements) > MaxTransaction:
		members := make([]string, len(in.TransactStatements))
		body := bodyList(body, "TransactStatements")
		for i, s := range in.TransactStatements {
			members[i] = "ParameterizedStatement(statement=" + echoString(s.Statement) + ", parameters=" + echoParams(s.Parameters, bodyParams(body, i)) +
				", returnValuesOnConditionCheckFailure=" + echoOnFailure(s.ReturnValuesOnConditionCheckFailure) + ")"
		}
		c.add("["+strings.Join(members, ", ")+"]", "transactStatements", "Member must have length less than or equal to "+strconv.Itoa(MaxTransaction))
	}
	for i, s := range in.TransactStatements {
		p := "transactStatements." + strconv.Itoa(i+1) + ".member."
		c.onFailure(s.ReturnValuesOnConditionCheckFailure, p+"returnValuesOnConditionCheckFailure")
		c.statement(s.Statement, p+"statement")
		c.parameters(s.Parameters, p+"parameters")
	}
	c.capacity(in.ReturnConsumedCapacity)
	return c.err()
}

// The echo of a request member is Java's toString of the service's model
// classes.

func echoString(s *string) string {
	if s == nil {
		return "null"
	}
	return *s
}

func echoBool(b *bool) string {
	if b == nil {
		return "null"
	}
	return strconv.FormatBool(*b)
}

func echoOnFailure(v *api.ReturnValuesOnConditionCheckFailure) string {
	if v == nil {
		return "null"
	}
	return string(*v)
}

// requestBody is the body of the request being served, nil without.
func requestBody(ctx context.Context) []byte {
	if r, ok := protocol.RequestFromContext(ctx); ok {
		return r.Body
	}
	return nil
}

// bodyMember is member name of a JSON object, nil when it has none.
func bodyMember(raw json.RawMessage, name string) json.RawMessage {
	var m map[string]json.RawMessage
	_ = json.Unmarshal(raw, &m)
	return m[name]
}

func bodyList(raw json.RawMessage, name string) []json.RawMessage {
	var l []json.RawMessage
	_ = json.Unmarshal(bodyMember(raw, name), &l)
	return l
}

func bodyParams(statements []json.RawMessage, i int) []json.RawMessage {
	return bodyList(entryOf(statements, i), "Parameters")
}

func entryOf(l []json.RawMessage, i int) json.RawMessage {
	if i >= len(l) {
		return nil
	}
	return l[i]
}

func echoParams(p []types.AV, body []json.RawMessage) string {
	if p == nil {
		return "null"
	}
	out := make([]string, len(p))
	for i, v := range p {
		out[i] = echoAV(v, entryOf(body, i))
	}
	return "[" + strings.Join(out, ", ") + "]"
}

func echoBuffer(b []byte) string {
	n := strconv.Itoa(len(b))
	return "java.nio.HeapByteBuffer[pos=0 lim=" + n + " cap=" + n + "]"
}

// echoAV prints an attribute value as the service's AttributeValue class:
// every member, unset ones null. body is its JSON, which gives the members of
// a map in the request's order: the service lists them as a java.util.HashMap
// filled in that order does (package javamap).
func echoAV(v types.AV, body json.RawMessage) string {
	f := map[string]string{}
	switch v.Kind {
	case types.KindS:
		f["s"] = v.S
	case types.KindN:
		f["n"] = v.N
	case types.KindB:
		f["b"] = echoBuffer(v.B)
	case types.KindSS:
		f["sS"] = "[" + strings.Join(v.SS, ", ") + "]"
	case types.KindNS:
		f["nS"] = "[" + strings.Join(v.NS, ", ") + "]"
	case types.KindBS:
		bs := make([]string, len(v.BS))
		for i, b := range v.BS {
			bs[i] = echoBuffer(b)
		}
		f["bS"] = "[" + strings.Join(bs, ", ") + "]"
	case types.KindM:
		keys := protocol.BodyKeys(body, "M")
		if len(keys) != len(v.M) { // without its body
			keys = slices.Sorted(maps.Keys(v.M))
		}
		m := bodyMember(body, "M")
		ms := make([]string, len(keys))
		for i, k := range javamap.Order(keys) {
			ms[i] = k + "=" + echoAV(v.M[k], bodyMember(m, k))
		}
		f["m"] = "{" + strings.Join(ms, ", ") + "}"
	case types.KindL:
		l := bodyList(body, "L")
		ls := make([]string, len(v.L))
		for i, x := range v.L {
			ls[i] = echoAV(x, entryOf(l, i))
		}
		f["l"] = "[" + strings.Join(ls, ", ") + "]"
	case types.KindNULL:
		f["nULL"] = "true"
	case types.KindBOOL:
		f["bOOL"] = strconv.FormatBool(v.BOOL)
	}
	names := []string{"s", "n", "b", "iNT", "dECIMAL", "dOUBLE", "sS", "nS", "bS", "iNTSET", "dECIMALSET", "dOUBLESET", "m", "l", "nULL", "bOOL"}
	parts := make([]string, len(names))
	for i, n := range names {
		val, ok := f[n]
		if !ok {
			val = "null"
		}
		parts[i] = n + "=" + val
	}
	return "AttributeValue(" + strings.Join(parts, ", ") + ")"
}
