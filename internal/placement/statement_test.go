package placement_test

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/partiql/exec"
)

// TestLongStatement: a PartiQL statement longer than the operations take
// (C5: a few MiB of nested parentheses overflowed the router's stack)
// answers through the router what one cell answers: the
// ValidationException of the request checks, whether the router's parse
// names its table (deep, or-chain) or refuses it unread (huge).
func TestLongStatement(t *testing.T) {
	c := newCells(t)
	_, url := c.router(t, nil)
	direct := httptest.NewServer(c.a)
	t.Cleanup(direct.Close)
	n := exec.MaxStatementLength
	for name, stmt := range map[string]string{
		"deep":     "SELECT * FROM review_t WHERE " + strings.Repeat("(", n) + "a" + strings.Repeat(")", n),
		"or-chain": "SELECT * FROM review_t WHERE a = 1" + strings.Repeat(" OR a = 1", n/9+1),
		"huge":     "SELECT * FROM review_t WHERE " + strings.Repeat("(", 1<<20) + "a" + strings.Repeat(")", 1<<20),
	} {
		t.Run(name, func(t *testing.T) {
			for _, op := range []string{"ExecuteStatement", "ExecuteTransaction", "BatchExecuteStatement"} {
				var body map[string]any
				switch op {
				case "ExecuteStatement":
					body = map[string]any{"Statement": stmt}
				case "ExecuteTransaction":
					body = map[string]any{"TransactStatements": []any{map[string]any{"Statement": stmt}}}
				default:
					body = map[string]any{"Statements": []any{map[string]any{"Statement": stmt}}}
				}
				st, got := call(t, url, op, body)
				dst, want := call(t, direct.URL, op, body)
				if st != dst || errName(got) != errName(want) || got["message"] != want["message"] || got["Message"] != want["Message"] {
					t.Fatalf("%s: router %d %s, one cell %d %s", op, st, errName(got), dst, errName(want))
				}
				if st != 400 || !strings.HasSuffix(errName(got), "ValidationException") {
					t.Fatalf("%s: %d %s, want ValidationException", op, st, errName(got))
				}
			}
		})
	}
}
