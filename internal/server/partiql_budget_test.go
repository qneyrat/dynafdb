package server_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/fdbx"
)

// A PartiQL write whose retry budget is spent must answer as the matching
// API call, 503 ServiceUnavailable (TestRetryExhaustedIsRetriedBySDK).
func TestPartiQLSpentBudget(t *testing.T) {
	e := newSeamEnv(t)
	ddbPost(t, e.url, "CreateTable", `{"TableName":"seam_q","BillingMode":"PAY_PER_REQUEST","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}]}`)
	f := &fdbx.Faults{}
	e.db.SetFaults(f)
	e.db.SetRetryBudget(60 * time.Millisecond) // under ten attempts: no TransactionConflict
	for _, c := range []struct{ op, body string }{
		{"PutItem", `{"TableName":"seam_q","Item":{"pk":{"S":"k"}}}`},
		{"ExecuteStatement", `{"Statement":"INSERT INTO seam_q VALUE {'pk': 'k'}"}`},
		{"BatchExecuteStatement", `{"Statements":[{"Statement":"INSERT INTO seam_q VALUE {'pk': 'k'}"}]}`},
		{"ExecuteTransaction", `{"TransactStatements":[{"Statement":"INSERT INTO seam_q VALUE {'pk': 'k'}"}]}`},
	} {
		f.ConflictNext(1 << 20)
		st, b := ddbPost(t, e.url, c.op, c.body)
		f.ConflictNext(-(1 << 20))
		l := e.rec.last(t)
		var re *fdbx.RetryError
		if st != 503 || !strings.Contains(b, "ServiceUnavailable") || l.panicked || !errors.As(l.cause, &re) {
			t.Errorf("%s: %d %s (handler panicked: %v)", c.op, st, b, l.panicked)
		}
	}
}
