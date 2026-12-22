package obs_test

import (
	"fmt"
	"strings"
	"testing"
)

// PartiQL refusals are counted per table too: Call.Tables reads the
// statements.
func TestThrottledPartiQLLabels(t *testing.T) {
	e := newEnv(t, envOpts{throttle: true})
	e.must("CreateTable", `{"TableName":"obs_pq","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],
		"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"ProvisionedThroughput":{"ReadCapacityUnits":1,"WriteCapacityUnits":1}}`)
	refused := 0
	for i := range 20 {
		st, m := e.call("ExecuteStatement", fmt.Sprintf(`{"Statement":"INSERT INTO obs_pq VALUE {'pk': 'k%d'}"}`, i))
		if st == 400 && strings.HasSuffix(fmt.Sprint(m["__type"]), "#ProvisionedThroughputExceededException") {
			refused++
		} else if st != 200 {
			t.Fatalf("insert: %d %v", st, m)
		}
	}
	if refused == 0 {
		t.Fatal("never throttled at 1 WCU")
	}
	k := `dynafdb_throttled_requests_total{error="ProvisionedThroughputExceededException",operation="ExecuteStatement",table="obs_pq"}`
	if got, ok := e.scrape()[k]; !ok || got != float64(refused) {
		t.Errorf("%s = %v (present %v), want %d", k, got, ok, refused)
	}
}
