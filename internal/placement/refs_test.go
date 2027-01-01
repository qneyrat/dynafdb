package placement

import (
	"slices"
	"testing"
)

// The router reads the tables and page sizes of a request as the cells do:
// exact member names, the last of repeated ones, numbers truncated.
func TestReadRequest(t *testing.T) {
	x := readRefs([]byte(`{"TableName":"z","TableName":"a","tablename":"b","StreamArn":5,"TableCreationParameters":{"TableName":"c","TABLENAME":"d"}}`))
	if str(x.TableName) != "a" || str(x.StreamArn) != "" || x.TableCreationParameters == nil || str(x.TableCreationParameters.TableName) != "c" {
		t.Errorf("refs %+v", x)
	}
	names, ok := transactTables([]byte(`{"TransactItems":[{"Put":{"TableName":"a","tablename":"b"}},{"Get":{"TableName":"c"}}],"transactitems":[]}`))
	if !ok || !slices.Equal(names, []string{"a", "c"}) {
		t.Errorf("transaction tables %v, %v", names, ok)
	}
	names, ok = transactionStatementTables([]byte(`{"TransactStatements":[{"Statement":"SELECT * FROM a","statement":"SELECT * FROM b"}]}`))
	if !ok || !slices.Equal(names, []string{"a"}) {
		t.Errorf("statement tables %v, %v", names, ok)
	}
	for body, want := range map[string]int{`{"Limit":5.5}`: 5, `{"Limit":7}`: 7, `{"limit":7}`: 100, `{"Limit":0}`: 100, `{}`: 100} {
		if got := pageLimit([]byte(body), "Limit", 100, 100); got != want {
			t.Errorf("%s: page of %d, want %d", body, got, want)
		}
	}
}
