package expr

import (
	"testing"

	"github.com/qneyrat/dynafdb/internal/types"
)

// FuzzReviewParse: no expression of at most 4096 characters may panic the
// parsers (panics are recovered per request, but are still 500s).
func FuzzReviewParse(f *testing.F) {
	for _, s := range []string{"a = :v", "SET a = a + :v, #n[3].b = list_append(:v, a)", "attribute_exists(a.b[1]) AND NOT (a IN (:v, :w))",
		"REMOVE a[0], b.c", "ADD s :v DELETE t :w", "a, b.c[2], #n", "size(a) BETWEEN :v AND :w", "begins_with(#n, :v) OR contains(a, :w)",
		"((((((((((a = :v))))))))))", "if_not_exists(a, :v)"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		mk := func() *Env {
			return &Env{Names: map[string]string{"#n": "n"}, Values: map[string]types.AV{":v": types.S("x"), ":w": types.N("1")}}
		}
		_, _ = ParseCondition(s, mk())
		_, _ = ParseFilter(s, mk())
		_, _ = ParseKeyCondition(s, mk())
		_, _ = ParseUpdate(s, mk())
		_, _ = ParseProjection(s, mk())
	})
}
