package txn_test

import (
	"context"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/txn"
)

// The token records a move copies to the other cell (TokensOf): a token
// that continues another after a U+0000 is a record of its own.
func TestMoveTokensWithNUL(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, "mvt")
	for _, tok := range []string{"a", "a\x00b"} {
		if _, err := e.x.TransactWriteItems(ctx, &api.TransactWriteItemsInput{ClientRequestToken: api.Ptr(tok), TransactItems: []api.TransactWriteItem{addN("mvt", "k", 1)}}, nil); err != nil {
			t.Fatal(err)
		}
	}
	begin, _ := e.x.TokensRange()
	recs, err := fdbx.Read(ctx, e.db, func(tr fdb.ReadTransaction) ([]txn.TokenRecord, error) {
		recs, _, err := e.x.TokensOf(tr, "mvt", begin, 1000)
		return recs, err
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 2 {
		t.Fatalf("%d records to move, want 2: a request sent again after the move is applied again", len(recs))
	}
}
