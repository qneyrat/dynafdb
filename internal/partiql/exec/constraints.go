package exec

import (
	"sort"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/qneyrat/dynafdb/internal/api"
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
func batchConstraints(in *api.BatchExecuteStatementInput) error {
	var c constraints
	c.capacity(in.ReturnConsumedCapacity)
	switch {
	case in.Statements == nil:
		c.null("statements")
	case len(in.Statements) == 0:
		c.add("[]", "statements", consTooShort)
	case len(in.Statements) > MaxBatch:
		members := make([]string, len(in.Statements))
		for i, s := range in.Statements {
			members[i] = "BatchStatementRequest(statement=" + echoString(s.Statement) + ", parameters=" + echoParams(s.Parameters) +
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
func transactionConstraints(in *api.ExecuteTransactionInput) error {
	var c constraints
	c.clientToken(in.ClientRequestToken)
	switch {
	case in.TransactStatements == nil:
		c.null("transactStatements")
	case len(in.TransactStatements) == 0:
		c.add("[]", "transactStatements", consTooShort)
	case len(in.TransactStatements) > MaxTransaction:
		members := make([]string, len(in.TransactStatements))
		for i, s := range in.TransactStatements {
			members[i] = "ParameterizedStatement(statement=" + echoString(s.Statement) + ", parameters=" + echoParams(s.Parameters) +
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

func echoParams(p []types.AV) string {
	if p == nil {
		return "null"
	}
	out := make([]string, len(p))
	for i, v := range p {
		out[i] = echoAV(v)
	}
	return "[" + strings.Join(out, ", ") + "]"
}

func echoBuffer(b []byte) string {
	n := strconv.Itoa(len(b))
	return "java.nio.HeapByteBuffer[pos=0 lim=" + n + " cap=" + n + "]"
}

// echoAV prints an attribute value as the service's AttributeValue class:
// every member, unset ones null.
func echoAV(v types.AV) string {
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
		keys := javaMapOrder(v.M)
		ms := make([]string, len(keys))
		for i, k := range keys {
			ms[i] = k + "=" + echoAV(v.M[k])
		}
		f["m"] = "{" + strings.Join(ms, ", ") + "}"
	case types.KindL:
		ls := make([]string, len(v.L))
		for i, x := range v.L {
			ls[i] = echoAV(x)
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

// javaMapOrder is the iteration order of a java.util.HashMap filled with the
// keys: by bucket of the spread String.hashCode, in a table that doubles
// past three quarters full or when a bucket would hold more than eight keys
// in a table of fewer than 64 buckets. Keys of one bucket keep the request's
// order, which a Go map loses: they are taken in sorted order (not
// verified); a bucket the service would make a tree is not modeled.
func javaMapOrder(m map[string]types.AV) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	spread := make(map[string]uint32, len(keys))
	for _, k := range keys {
		var h int32
		for _, u := range utf16.Encode([]rune(k)) {
			h = 31*h + int32(u)
		}
		x := uint32(h)
		spread[k] = x ^ (x >> 16)
	}
	n := uint32(16)
	for n*3/4 < uint32(len(keys)) {
		n *= 2
	}
	for n < 64 {
		count := map[uint32]int{}
		over := false
		for _, k := range keys {
			b := spread[k] & (n - 1)
			count[b]++
			if count[b] > 8 {
				over = true
			}
		}
		if !over {
			break
		}
		n *= 2
	}
	sort.SliceStable(keys, func(i, j int) bool { return spread[keys[i]]&(n-1) < spread[keys[j]]&(n-1) })
	return keys
}
