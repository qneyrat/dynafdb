package partiql

import (
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
)

// TestReviewParseDeepNestingChild is the child of TestReviewParseDeepNesting:
// it parses a statement of a few MiB (well under the 16 MiB body limit) made
// of nested parentheses, as globaltables.StatementTable (front.go
// requestTables) and placement.statementTable do before the 8192 character
// check of partiql/exec.
func TestReviewParseDeepNestingChild(t *testing.T) {
	if os.Getenv("REVIEW_PARTIQL_CHILD") != "1" {
		t.Skip("child only")
	}
	n := 4 << 20 // 4 MiB of '('
	if v := os.Getenv("REVIEW_PARTIQL_N"); v != "" {
		n, _ = strconv.Atoi(v)
	}
	src := "SELECT * FROM t WHERE " + strings.Repeat("(", n) + "a" + strings.Repeat(")", n)
	_, _ = Parse(src) // an error is fine; a crash is not
}

// TestReviewParseDeepNesting: Parse must return (a value or an error) on a
// deeply nested statement, never kill the process. A Go stack overflow is
// a fatal error: protocol.ServeHTTP's recover cannot catch it.
func TestReviewParseDeepNesting(t *testing.T) {
	cmd := exec.Command(os.Args[0], "-test.run=^TestReviewParseDeepNestingChild$", "-test.v")
	cmd.Env = append(os.Environ(), "REVIEW_PARTIQL_CHILD=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		s := string(out)
		if len(s) > 600 {
			s = s[:600]
		}
		t.Fatalf("partiql.Parse on a 8 MiB nested statement crashed the process: %v\n%s", err, s)
	}
}
