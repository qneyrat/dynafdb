package globaltables_test

import (
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/globaltables"
	"github.com/qneyrat/dynafdb/internal/partiql/exec"
)

// TestStatementTableTooLong: the MRSC front parses a raw statement before
// the request checks (C5: a few MiB of nested parentheses overflowed its
// stack). partiql.Parse refuses a statement longer than any request can
// carry (32768 bytes) before lexing it: it names no table, and the
// regional cell answers its validation error. A statement just past the
// 8192 characters still names its table, as in the placement router: the
// cell it goes to answers the same ValidationException.
func TestStatementTableTooLong(t *testing.T) {
	head := "SELECT * FROM t WHERE a = 1"
	ok := head + strings.Repeat(" OR a = 1", (exec.MaxStatementLength-len(head))/9)
	if got := globaltables.StatementTable(ok); got != "t" {
		t.Fatalf("statement of %d characters: table %q", len(ok), got)
	}
	over := ok + strings.Repeat(" OR a = 1", 2)
	if got := globaltables.StatementTable(over); got != "t" {
		t.Fatalf("statement of %d characters: table %q, want t", len(over), got)
	}
	long := head + strings.Repeat(" OR a = 1", 4*exec.MaxStatementLength/9+1)
	if got := globaltables.StatementTable(long); got != "" {
		t.Fatalf("statement of %d bytes: table %q, want none", len(long), got)
	}
	deep := "SELECT * FROM t WHERE " + strings.Repeat("(", 1<<20) + "a" + strings.Repeat(")", 1<<20)
	if got := globaltables.StatementTable(deep); got != "" {
		t.Fatalf("deep statement: table %q", got)
	}
}
