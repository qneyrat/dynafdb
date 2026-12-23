package protocol

import (
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/types"
)

func reviewDeepBodies() map[string]string {
	const n = 1 << 20
	l := strings.Repeat(`{"L":[`, n) + `{"S":"x"}` + strings.Repeat(`]}`, n)
	m := strings.Repeat(`{"M":{"a":`, n) + `{"S":"x"}` + strings.Repeat(`}}`, n)
	arr := strings.Repeat(`[`, n) + strings.Repeat(`]`, n)
	obj := strings.Repeat(`{"a":`, n) + `1` + strings.Repeat(`}`, n)
	return map[string]string{
		"item-L":        `{"TableName":"tbl","Item":{"pk":` + l + `}}`,
		"item-M":        `{"TableName":"tbl","Item":{"pk":` + m + `}}`,
		"unknown-top":   `{"TableName":"tbl","Zzz":` + arr + `}`,
		"unknown-in-av": `{"TableName":"tbl","Item":{"pk":{"S":"x","Q":` + obj + `}}}`,
		"tablename-arr": `{"TableName":` + arr + `}`,
	}
}

func TestReviewDeepNestingChild(t *testing.T) {
	name := os.Getenv("REVIEW_NEST_CHILD")
	if name == "" {
		t.Skip("child only")
	}
	body := reviewDeepBodies()[name]
	if CheckSyntax([]byte(body)) != nil {
		return
	}
	var in api.PutItemInput
	_ = Unmarshal([]byte(body), &in)
	_, _ = types.ParseItem([]byte(body))
}

// TestReviewDeepNesting: ~1M levels of nesting in a PutItem body (a few MiB)
// must give an error, not a fatal stack overflow.
func TestReviewDeepNesting(t *testing.T) {
	for name := range reviewDeepBodies() {
		cmd := exec.Command(os.Args[0], "-test.run=^TestReviewDeepNestingChild$")
		cmd.Env = append(os.Environ(), "REVIEW_NEST_CHILD="+name)
		if out, err := cmd.CombinedOutput(); err != nil {
			s := string(out)
			if len(s) > 400 {
				s = s[:400]
			}
			t.Errorf("%s: process crashed: %v\n%s", name, err, s)
		}
	}
}
