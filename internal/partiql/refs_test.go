package partiql

import (
	"strings"
	"testing"
)

// TestStatementRefTooLong: StatementRef runs on every PartiQL request,
// before the request checks, on a raw statement as long as the body
// (16 MiB). Up to the 8192 characters it names the table; past them, a
// statement that parses still names it (its handler refuses the request
// with the checks' ValidationException); past maxStatementBytes, Parse
// refuses it without lexing it, so it names nothing.
func TestStatementRefTooLong(t *testing.T) {
	const maxLen = 8192 // exec.MaxStatementLength
	ok := `SELECT * FROM "t" WHERE pk = 'a'`
	if ref, found := StatementRef(ok); !found || ref.Table != "t" {
		t.Fatalf("StatementRef(%q) = %+v, %v", ok, ref, found)
	}
	at := ok + strings.Repeat(" ", maxLen-len(ok))
	if ref, found := StatementRef(at); !found || ref.Table != "t" {
		t.Fatalf("statement of %d characters: %+v, %v, want table t", len(at), ref, found)
	}
	over := ok + strings.Repeat(" ", maxStatementBytes-len(ok)+1)
	if ref, found := StatementRef(over); found {
		t.Fatalf("statement of %d bytes: %+v, want no table", len(over), ref)
	}
	// 1 MiB of parentheses: refused without lexing (the lexer allocates a
	// token per parenthesis; only the SyntaxError is allocated).
	deep := "SELECT * FROM t WHERE " + strings.Repeat("(", 1<<19) + "a" + strings.Repeat(")", 1<<19)
	allocs := testing.AllocsPerRun(3, func() {
		if _, found := StatementRef(deep); found {
			t.Fatal("deep statement names a table")
		}
	})
	if allocs > 2 {
		t.Fatalf("StatementRef on %d bytes: %v allocations, want at most 2 (not lexed)", len(deep), allocs)
	}
}
