package backup

import (
	"context"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/fdbx"
)

// JournalKeys counts the journal keys of a table (tests).
func JournalKeys(ctx context.Context, s *Service, tableID string) (int, error) {
	b, e := s.l.logTable(tableID).FDBRangeKeys()
	return fdbx.Read(ctx, s.db, func(tr fdb.ReadTransaction) (int, error) {
		kvs, err := fdbx.ReadAll(tr, b.FDBKey(), e.FDBKey())
		return len(kvs), err
	})
}
