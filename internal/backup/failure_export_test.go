package backup

import (
	"context"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/fdbx"
)

// PITRState reads a table's PITR state (tests).
func PITRState(ctx context.Context, s *Service, tableID string) (*PITR, error) {
	return fdbx.Read(ctx, s.db, func(tr fdb.ReadTransaction) (*PITR, error) { return s.readPITR(tr, tableID) })
}

// RestoreTracked reports whether a restore of the target table ID is
// tracked (tests).
func RestoreTracked(ctx context.Context, s *Service, targetID string) (bool, error) {
	return fdbx.Read(ctx, s.db, func(tr fdb.ReadTransaction) (bool, error) {
		v, err := tr.Get(s.l.restoreKey(targetID)).Get()
		return v != nil, err
	})
}
