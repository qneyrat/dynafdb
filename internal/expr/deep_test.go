package expr

import (
	"strings"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/types"
)

// TestDeepParensLinear: a 4096-character condition made of unclosed '(' must not
// cost seconds of CPU. The redundant-parentheses replay used to run a fresh
// lookahead parser at every '(' (quadratic in the nesting depth).
func TestDeepParensLinear(t *testing.T) {
	env := func() *Env { return &Env{Values: map[string]types.AV{":v": types.S("x")}} }
	inputs := map[string]string{
		"unclosed":   strings.Repeat("(", maxExpressionSize),
		"unclosed+a": strings.Repeat("(", maxExpressionSize-8) + "a = :v",
		"closed":     strings.Repeat("(", 2000) + "a = :v" + strings.Repeat(")", 2000) + " AND",
		"not":        strings.Repeat("NOT (", 800) + "a",
	}
	for name, src := range inputs {
		start := time.Now()
		_, err := ParseCondition(src, env())
		d := time.Since(start)
		if err == nil {
			t.Fatalf("%s: parsed", name)
		}
		t.Logf("%s: %v (%v)", name, d, err)
		if limit := time.Second * time.Duration(raceFactor); d > limit {
			t.Errorf("%s: took %v, want under %v", name, d, limit)
		}
	}
}

// raceFactor scales time limits under the race detector (see race_test.go).
var raceFactor = 1
