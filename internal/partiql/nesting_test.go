package partiql

import (
	"errors"
	"strings"
	"testing"
)

// TestParseNestingBound: a statement nested deeper than maxNesting is a
// syntax error, whatever recursion it nests (a Go stack overflow would kill
// the process, and the server's interceptors parse statements before the
// 8192 character limit). Each form is nested 20 times under maxNesting-10
// parentheses: it must count its own levels to reach the bound.
func TestParseNestingBound(t *testing.T) {
	rep := strings.Repeat
	k := maxNesting - 10
	deep := func(x string) string { return rep("(", k) + x + rep(")", k) }
	const n = 20
	where := "SELECT * FROM t WHERE a = "
	for name, src := range map[string]string{
		"parens":      where + deep(rep("(", n)+"a"+rep(")", n)),
		"list":        where + deep(rep("[", n)+"1"+rep("]", n)),
		"struct":      where + deep(rep("{'k': ", n)+"1"+rep("}", n)),
		"bag":         where + deep(rep("<<", n)+"1"+rep(">>", n)),
		"not":         where + deep(rep("NOT ", n)+"b"),
		"minus":       where + deep(rep("- ", n)+"1"),
		"plus":        where + deep(rep("+", n)+"1"),
		"minus-plus":  where + deep(rep("-+", n)+"1"),
		"call":        where + deep(rep("f(", n)+"1"+rep(")", n)),
		"bracket":     where + deep(rep("a[", n)+"1"+rep("]", n)),
		"subquery":    where + deep(rep("(SELECT * FROM ", n)+"t"+rep(")", n)),
		"from select": where + deep(rep("SELECT * FROM ", n)+"t"),
		"from first":  where + deep(rep("FROM ", n)+"t"+rep(" DELETE", n)),
		"set path":    "UPDATE t SET a[" + deep(rep("a[", n)+"1"+rep("]", n)) + "] = 1",
	} {
		if len(src) > maxStatementBytes {
			t.Fatalf("%s: %d bytes", name, len(src))
		}
		_, err := Parse(src)
		var se *SyntaxError
		if !errors.As(err, &se) || se.Reason() != MsgNestingShort {
			t.Errorf("%s: Parse = %v, want the syntax error %q", name, err, MsgNestingShort)
		} else if !strings.HasPrefix(err.Error(), MsgSyntaxPrefix) {
			t.Errorf("%s: message %q lacks the syntax prefix", name, err)
		}
		if _, ok := StatementRef(src); ok {
			t.Errorf("%s: StatementRef names a table", name)
		}
	}
}

// TestParseNestingWithinLength: the bounds never refuse a statement of at
// most 8192 characters (exec.MaxStatementLength), however deep (DynamoDB
// Local answers 3156 nested parentheses) or wide its characters are.
func TestParseNestingWithinLength(t *testing.T) {
	const maxLen = 8192
	head := "SELECT * FROM t WHERE "
	fill := func(open, mid, close, tail string) string {
		k := (maxLen - len(head) - len(mid) - len(tail)) / (len(open) + len(close))
		return head + strings.Repeat(open, k) + mid + strings.Repeat(close, k) + tail
	}
	wide := head + "a = '" + strings.Repeat("\U0001F600", maxLen-len(head)-6) + "'"
	for name, src := range map[string]string{
		"parens":  fill("(", "a", ")", " = 1"),
		"plus":    fill("+", "a = 1", "", ""),
		"signs":   fill("+-", "a = 1", "", ""),
		"list":    fill("[", "a", "]", ""),
		"bracket": fill("a[", "1", "]", " = 1"),
		"call":    fill("f(", "1", ")", " = 1"),
		"wide":    wide,
	} {
		if n := len([]rune(src)); n > maxLen {
			t.Fatalf("%s: %d characters", name, n)
		}
		if _, err := Parse(src); err != nil {
			t.Errorf("%s (%d characters): %v", name, len([]rune(src)), err)
		}
	}
	// Only open parentheses: as deep as the length allows, then the end of
	// the statement, answered "Unexpected term" as without the bound.
	_, err := Parse(strings.Repeat("(", maxLen))
	var se *SyntaxError
	if !errors.As(err, &se) || se.Reason() != "Unexpected term" {
		t.Errorf("%d open parentheses: got %v, want Unexpected term", maxLen, err)
	}
}

// TestParseTooLong: a statement no request can carry is refused before it
// is lexed (the tokens of a few MiB take gigabytes).
func TestParseTooLong(t *testing.T) {
	src := "SELECT * FROM t WHERE a = '" + strings.Repeat("x", maxStatementBytes) + "'"
	_, err := Parse(src)
	var se *SyntaxError
	if !errors.As(err, &se) || se.Reason() != msgTooLong {
		t.Fatalf("Parse = %v, want the syntax error %q", err, msgTooLong)
	}
}
