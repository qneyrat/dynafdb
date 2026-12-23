package backup

import (
	"context"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/keys"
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

// ForgetHistoryStart zeroes a table's PITR.LogStart, as a PITR state
// enabled by a version without it (tests).
func ForgetHistoryStart(ctx context.Context, s *Service, tableID string) error {
	_, err := fdbx.Run(ctx, s.db, func(tr fdb.Transaction) (struct{}, error) {
		st, err := s.readPITR(tr, tableID)
		if err != nil || st == nil {
			return struct{}{}, err
		}
		st.LogStart = keys.Versionstamp{}
		return struct{}{}, s.writePITR(tr, st)
	})
	return err
}

// HasHistoryStart reports whether a table's PITR state has a LogStart
// (tests).
func HasHistoryStart(ctx context.Context, s *Service, tableID string) (bool, error) {
	return fdbx.Read(ctx, s.db, func(tr fdb.ReadTransaction) (bool, error) {
		st, err := s.readPITR(tr, tableID)
		return st != nil && st.LogStart != (keys.Versionstamp{}), err
	})
}

// PinForRead pins the base's end of a table's PITR state as MaterializeAt
// does, lease included unless legacy (an earlier version's pin), and
// never unpins: a reader that died (tests). It returns the pin.
func PinForRead(ctx context.Context, s *Service, tableID string, legacy bool) (string, error) {
	pin := readPinPrefix + "dead"
	if legacy {
		pin += "-legacy"
	}
	_, err := fdbx.Run(ctx, s.db, func(tr fdb.Transaction) (struct{}, error) {
		st, err := s.readPITR(tr, tableID)
		if err != nil || st == nil {
			return struct{}{}, err
		}
		be, _, err := readVersionstamp(tr, s.l.baseEndKey(tableID))
		if err != nil {
			return struct{}{}, err
		}
		if st.Pins == nil {
			st.Pins = map[string]keys.Versionstamp{}
		}
		st.Pins[pin] = be
		if !legacy {
			s.renewReadPin(tr, tableID, pin)
		}
		return struct{}{}, s.writePITR(tr, st)
	})
	return pin, err
}

// AfterFillStep sets a function run after each step of MaterializeAt's
// copy and replay (tests).
func AfterFillStep(s *Service, fn func()) { s.afterFillStep = fn }

// AfterSearchShard sets a function run in each step of a maintenance cut
// search, after the shard it searched: kind is "start" (a legacy state's
// LogStart) or "compact" (tests).
func AfterSearchShard(s *Service, fn func(kind string, shard int)) { s.afterSearchShard = fn }
