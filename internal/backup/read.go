package backup

import (
	"context"
	"encoding/binary"
	"errors"
	"strings"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Image is a consistent state of a table kept in the FDB store: the
// table's items at one commit (Cut), with its key schema.
type Image struct {
	ID    string
	Table *catalog.Table // the table's descriptor when the image was made
	KS    types.KeySchema
	Cut   keys.Versionstamp
	At    time.Time // the time the image stands for
}

// ErrCompacting is returned by MaterializeAt while a compaction moves the
// base forward: retry later.
var ErrCompacting = errors.New("backup: PITR base compaction in progress")

// MaterializeAt writes the state of a table with point-in-time recovery at
// time at into a new image of the FDB store (the base copied, then the
// journal replayed up to the cut of at), in this process, one transaction
// per step. The caller reads it with Store().Scan and removes it with
// Store().Drop. ExportTableToPointInTime reads its items this way.
//
// Errors are the API's: ResourceNotFound-like TableNotFoundException for a
// missing table, PointInTimeRecoveryUnavailableException, and
// InvalidRestoreTimeException outside [EarliestRestorableDateTime,
// LatestRestorableDateTime].
func (s *Service) MaterializeAt(ctx context.Context, table string, at time.Time) (*Image, error) {
	type pre struct {
		t       *catalog.Table
		st      *PITR
		limit   keys.Versionstamp
		baseEnd keys.Versionstamp
	}
	p, err := fdbx.Read(ctx, s.db, func(tr fdb.ReadTransaction) (pre, error) {
		t, err := s.cat.Lookup(tr, table)
		if err != nil {
			return pre{}, err
		}
		if t == nil || !t.Active() {
			return pre{}, tableNotFound(table)
		}
		st, err := s.readPITR(tr, t.ID)
		if err != nil {
			return pre{}, err
		}
		if st == nil || !st.Enabled || !st.BaseReady {
			return pre{}, pitrNotReady(table, st)
		}
		rv, err := tr.GetReadVersion().Get()
		if err != nil {
			return pre{}, err
		}
		be, _, err := readVersionstamp(tr, s.l.baseEndKey(t.ID))
		return pre{t: t, st: st, limit: versionVS(rv), baseEnd: be}, err
	})
	if err != nil {
		return nil, err
	}
	if earliest, _ := s.earliest(p.st); at.Before(earliest) || at.After(s.latest()) {
		return nil, invalidRestoreTime("Invalid restore time: outside the restorable window") // not verified
	}
	cut, err := s.cutAt(ctx, p.t.ID, at, p.limit)
	if err != nil {
		return nil, err
	}
	if vsLess(cut, p.baseEnd) {
		cut = p.baseEnd
	}
	pin := readPinPrefix + protocol.NewUUID()
	img := &Image{ID: "t-" + protocol.NewUUID(), Table: p.t, KS: p.t.KeySchema, Cut: cut, At: at}
	_, err = fdbx.Run(ctx, s.db, func(tr fdb.Transaction) (struct{}, error) {
		st, err := s.readPITR(tr, p.t.ID)
		if err != nil {
			return struct{}{}, err
		}
		if st == nil || !st.Enabled || st.Base != p.st.Base {
			return struct{}{}, pitrUnavailable(table)
		}
		if st.Compacting {
			return struct{}{}, ErrCompacting
		}
		if be, ok, err := readVersionstamp(tr, s.l.baseEndKey(p.t.ID)); err != nil {
			return struct{}{}, err
		} else if !ok || vsLess(cut, be) { // a compaction ended since the cut was computed
			return struct{}{}, ErrCompacting
		}
		if st.Pins == nil {
			st.Pins = map[string]keys.Versionstamp{}
		}
		st.Pins[pin] = cut
		s.renewReadPin(tr, p.t.ID, pin)
		return struct{}{}, s.writePITR(tr, st)
	})
	if err != nil {
		return nil, err
	}
	defer func() {
		_, _ = fdbx.Run(context.WithoutCancel(ctx), s.db, func(tr fdb.Transaction) (struct{}, error) {
			return struct{}{}, s.unpin(tr, p.t.ID, pin)
		})
	}()
	if err := s.fillImage(ctx, p.st.Base, p.st.LogStart, img, pin); err != nil {
		_ = s.store.Drop(context.WithoutCancel(ctx), img.ID)
		return nil, err
	}
	return img, nil
}

// readPinPrefix starts the names of MaterializeAt's pins.
const readPinPrefix = "read-"

// legacyReadPinGrace is the lease the maintenance job gives a read pin
// found without one (set by a version without leases, maybe still alive).
const legacyReadPinGrace = time.Hour

// ErrReadPinExpired is returned by MaterializeAt (ReadTableAt) when its
// pin was removed by the maintenance job: no step of the read renewed it
// for Config.ReadPinLease. A compaction may have moved the base since: the
// read fails rather than mix two states.
var ErrReadPinExpired = errors.New("backup: the pin of the read expired (no progress for ReadPinLease)")

// renewReadPin sets the lease of a read pin to now + ReadPinLease.
func (s *Service) renewReadPin(tr fdb.Transaction, tableID, pin string) {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], uint64(s.cfg.Now().Add(s.cfg.ReadPinLease).UnixMilli()))
	tr.Set(s.l.pinLeaseKey(tableID, pin), b[:])
}

// holdReadPin checks, in a step of a read, that its pin still holds (the
// lease is read with a conflict: a step racing with its expiry retries and
// fails), and renews it. Every committed step thus read the base and the
// journal while the pin kept compactions away.
func (s *Service) holdReadPin(tr fdb.Transaction, tableID, pin string) error {
	v, err := tr.Get(s.l.pinLeaseKey(tableID, pin)).Get()
	if err != nil {
		return err
	}
	if v == nil {
		return ErrReadPinExpired
	}
	s.renewReadPin(tr, tableID, pin)
	return nil
}

// expireReadPins removes from st the read pins whose lease expired (their
// process died before unpinning), and gives a lease to those without one
// (pinned by an earlier version: legacyReadPinGrace, at least
// ReadPinLease); st is written when a pin went.
func (s *Service) expireReadPins(tr fdb.Transaction, st *PITR) error {
	now := s.cfg.Now()
	gone := false
	for pin := range st.Pins {
		if !strings.HasPrefix(pin, readPinPrefix) {
			continue
		}
		k := s.l.pinLeaseKey(st.TableID, pin)
		v, err := tr.Get(k).Get()
		if err != nil {
			return err
		}
		if len(v) != 8 {
			var b [8]byte
			binary.BigEndian.PutUint64(b[:], uint64(now.Add(max(legacyReadPinGrace, s.cfg.ReadPinLease)).UnixMilli()))
			tr.Set(k, b[:])
			continue
		}
		if now.UnixMilli() > int64(binary.BigEndian.Uint64(v)) {
			delete(st.Pins, pin)
			tr.Clear(k)
			gone = true
		}
	}
	if !gone {
		return nil
	}
	return s.writePITR(tr, st)
}

// fillImage copies the base into img then replays the journal from
// logStart (PITR.LogStart) to img.Cut onto it; each step holds the read's
// pin (holdReadPin).
func (s *Service) fillImage(ctx context.Context, base string, logStart keys.Versionstamp, img *Image, pin string) error {
	for seg := range s.cfg.Segments {
		begin, end, err := s.store.SegmentRange(base, seg, s.cfg.Segments)
		if err != nil {
			return err
		}
		for begin != nil {
			begin, err = fdbx.Run(ctx, s.db, func(tr fdb.Transaction) ([]byte, error) {
				if err := s.holdReadPin(tr, img.Table.ID, pin); err != nil {
					return nil, err
				}
				return s.copyRange(tr, s.store.view(base, img.KS), begin, end, func(item types.Item, size int) error {
					return s.store.PutTx(tr, img.ID, img.KS, item, size, true)
				})
			})
			if err != nil {
				return err
			}
			if s.afterFillStep != nil {
				s.afterFillStep()
			}
		}
	}
	for shard := range LogShards {
		sub := s.l.logShard(img.Table.ID, shard)
		begin := vsKey(sub, logStart)
		for begin != nil {
			var err error
			begin, err = fdbx.Run(ctx, s.db, func(tr fdb.Transaction) (fdb.Key, error) {
				if err := s.holdReadPin(tr, img.Table.ID, pin); err != nil {
					return nil, err
				}
				ents, more, err := readLog(tr.Snapshot(), sub, begin, vsKey(sub, img.Cut), false, s.cfg.StepRecords, s.cfg.StepBytes)
				if err != nil {
					return nil, err
				}
				last, err := lastPerKey(img.KS, ents, false)
				if err != nil {
					return nil, err
				}
				for _, e := range last {
					if e.Rec.New == nil {
						err = s.store.DeleteTx(tr, img.ID, img.KS, e.Rec.Key)
					} else {
						err = s.store.PutTx(tr, img.ID, img.KS, e.Rec.New, types.ItemSize(e.Rec.New), false)
					}
					if err != nil {
						return nil, err
					}
				}
				if !more {
					return nil, nil
				}
				return ents[len(ents)-1].End, nil
			})
			if err != nil {
				return err
			}
			if s.afterFillStep != nil {
				s.afterFillStep()
			}
		}
	}
	return nil
}

// ReadTableAt calls fn with every item of a table with point-in-time
// recovery as it was at time at, in key order (MaterializeAt, then a scan
// of the image, then its removal).
func (s *Service) ReadTableAt(ctx context.Context, table string, at time.Time, fn func(item types.Item) error) error {
	img, err := s.MaterializeAt(ctx, table, at)
	if err != nil {
		return err
	}
	defer func() { _ = s.store.Drop(context.WithoutCancel(ctx), img.ID) }()
	return s.scanImage(ctx, img.ID, img.KS, fn)
}

// ReadBackup calls fn with every item of an AVAILABLE backup, in key order.
func (s *Service) ReadBackup(ctx context.Context, backupArn string, fn func(item types.Item) error) error {
	b, err := fdbx.Read(ctx, s.db, func(tr fdb.ReadTransaction) (*Backup, error) { return s.resolve(tr, backupArn) })
	if err != nil {
		return err
	}
	if b.Status != StatusAvailable {
		return backupInUse("Backup is being created: " + backupArn)
	}
	return s.scanImage(ctx, b.image(), b.Source.KeySchema, fn)
}

func (s *Service) scanImage(ctx context.Context, image string, ks types.KeySchema, fn func(types.Item) error) error {
	var cursor []byte
	for {
		next, err := s.store.Scan(ctx, image, ks, cursor, s.cfg.StepItems, func(it types.Item, _ int) error { return fn(it) })
		if err != nil || next == nil {
			return err
		}
		cursor = next
	}
}
