package backup

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Materializations with jobs (ExportTableToPointInTime, package export).
// MaterializeAt builds an image in the calling process; these build one
// with jobs, so that a large table is copied by several workers and a
// worker that dies is replaced:
//
//	c, _ := svc.PrepareCut(ctx, table, &at)  // window check and cut, outside the transaction
//	fdbx.Run(..., func(tr) {
//		svc.PinTx(tr, c, pin)                 // nothing compacts or drops the base meanwhile
//		svc.MaterializeTx(tr, c, image, next) // base copy, then journal replay, then next
//	})
//	... next job: Store().ScanTx over Store().SegmentRange(image, i, n)
//	svc.UnpinTx(tr, c.Table.ID, pin); Store().DropTx(tr, image) // when done or failed
//
// ChangesTx builds instead, per key changed between two cuts, its last
// change (DecodeChange): incremental exports.
//
// A materialization is tied to the pin of its cut: once the pin is gone
// (UnpinTx: the caller gave up, e.g. its export failed and dropped the
// image), its steps stop writing and it does not enqueue next. When one of
// its jobs fails (MaxFailures), Next.Fail is enqueued instead of next, so
// that the caller ends what it was building (jobs.Handler.OnFail).
// Materializations enqueued by a version without these (no pin, no Fail
// in the job parameters; also when a worker of that version enqueued the
// journal phase) run to their end and have no failure path, as before.
// During a rolling upgrade, a worker of such a version that runs a step of
// a materialization enqueued by this one ignores Pin and Fail too: it may
// keep writing into an image whose caller already failed and dropped it,
// leaving orphan image data that nothing clears.

// Job kinds of the materializations.
const (
	// KindMaterializeBase copies a PITR base into a new image, one task per
	// segment (params: matParams).
	KindMaterializeBase = "backup.materialize-base"
	// KindMaterializeLog applies the journal records of one shard to an
	// image, one task per shard: the newest record before the cut for a
	// state, the last change between two cuts for changes (params:
	// matParams).
	KindMaterializeLog = "backup.materialize-log"
)

// Cut is a time of a table with point-in-time recovery resolved to a
// commit versionstamp (cut.go): the state at the cut holds exactly the
// writes committed before it.
type Cut struct {
	Table    *catalog.Table
	At       time.Time
	VS       keys.Versionstamp
	base     string
	logStart keys.Versionstamp // PITR.LogStart
	pin      string            // set by PinTx
}

// WindowError is returned by PrepareCut for a time outside the restorable
// window [Earliest, Latest].
type WindowError struct{ At, Earliest, Latest time.Time }

func (e *WindowError) Error() string {
	return fmt.Sprintf("backup: time %s outside [%s, %s]", e.At.UTC().Format(time.RFC3339), e.Earliest.UTC().Format(time.RFC3339), e.Latest.UTC().Format(time.RFC3339))
}

// Next is the job a materialization enqueues, in the transaction that
// ends it.
type Next struct {
	Kind   string          `json:"kind"`
	Params json.RawMessage `json:"params,omitempty"`
	Ranges [][2][]byte     `json:"ranges,omitempty"`
	// Fail, optional, is the job enqueued instead, in the transaction that
	// makes a job of the materialization FAILED.
	Fail *Next `json:"fail,omitempty"`
}

type matParams struct {
	TableID string             `json:"tableId"`
	Base    string             `json:"base"`
	Image   string             `json:"image"`
	KS      types.KeySchema    `json:"ks"`
	Cut     keys.Versionstamp  `json:"cut"`
	From    *keys.Versionstamp `json:"from,omitempty"` // changes in [From, Cut)
	// LogStart is the PITR state's: the state at Cut replays the journal
	// from there (zero in jobs queued before it was recorded).
	LogStart keys.Versionstamp `json:"logStart"`
	Next     Next              `json:"next"`
	// Pin is the pin of the cut (PinTx): the materialization stops when it
	// is gone ("" for jobs of earlier versions: never stops).
	Pin string `json:"pin,omitempty"`
}

// PrepareCut checks that table has point-in-time recovery with its base
// ready and computes the cut of at, or of the read version when at is nil
// (the current state; Cut.At is then now). A time outside the restorable
// window, before EarliestRestorableDateTime or after
// LatestRestorableDateTime (now - Config.LatestLag, as for the restores
// and MaterializeAt), is a *WindowError. A later time may have no stable
// cut yet: a write requested before it may commit up to CutMargin after
// it, so two reads of the same time could differ. That holds as long as
// LatestLag is at least CutMargin, which New does not enforce (tests use
// short lags with a fake clock); cmd/dynafdb raises a default lag to the
// margin and warns on an explicit lower one (Config.LatestLag). It
// runs its own transactions; PinTx then checks in the caller's
// transaction that the base did not move.
func (s *Service) PrepareCut(ctx context.Context, table string, at *time.Time) (*Cut, error) {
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
		be, ok, err := readVersionstamp(tr, s.l.baseEndKey(t.ID))
		if err == nil && !ok {
			err = pitrUnavailable(table)
		}
		return pre{t: t, st: st, limit: versionVS(rv), baseEnd: be}, err
	})
	if err != nil {
		return nil, err
	}
	now := s.cfg.Now()
	c := &Cut{Table: p.t, VS: p.limit, At: now, base: p.st.Base, logStart: p.st.LogStart}
	if at != nil {
		earliest, _ := s.earliest(p.st)
		if latest := now.Add(-s.cfg.LatestLag); at.Before(earliest) || at.After(latest) {
			return nil, &WindowError{At: *at, Earliest: earliest, Latest: latest}
		}
		c.At = *at
		if c.VS, err = s.cutAt(ctx, p.t.ID, *at, p.limit); err != nil {
			return nil, err
		}
	}
	if vsLess(c.VS, p.baseEnd) {
		c.VS = p.baseEnd
	}
	return c, nil
}

// PinTx pins the cut c in tr under the name pin: no compaction runs and
// neither the base nor the journal is dropped (PITR disabled, table
// deleted) until UnpinTx. ErrCompacting means a compaction runs or ran
// since PrepareCut: prepare the cut again later.
func (s *Service) PinTx(tr fdb.Transaction, c *Cut, pin string) error {
	st, err := s.readPITR(tr, c.Table.ID)
	if err != nil {
		return err
	}
	if st == nil || !st.Enabled || st.Base != c.base {
		return pitrUnavailable(c.Table.Name)
	}
	if st.Compacting {
		return ErrCompacting
	}
	if be, ok, err := readVersionstamp(tr, s.l.baseEndKey(c.Table.ID)); err != nil {
		return err
	} else if !ok || vsLess(c.VS, be) {
		return ErrCompacting
	}
	if st.Pins == nil {
		st.Pins = map[string]keys.Versionstamp{}
	}
	c.pin = pin
	if cur, ok := st.Pins[pin]; ok && !vsLess(c.VS, cur) {
		return nil
	}
	st.Pins[pin] = c.VS
	return s.writePITR(tr, st)
}

// UnpinTx removes a pin set by PinTx.
func (s *Service) UnpinTx(tr fdb.Transaction, tableID, pin string) error {
	return s.unpin(tr, tableID, pin)
}

// MaterializeTx starts, in tr, the jobs that write the state of the table
// at c into the new image (the base copied by segment, then the journal
// before c replayed by shard), then enqueue next. c must be pinned
// (PinTx) until the image is no longer read; the materialization stops
// when the pin is removed.
func (s *Service) MaterializeTx(tr fdb.Transaction, c *Cut, image string, next Next) error {
	p := matParams{TableID: c.Table.ID, Base: c.base, Image: image, KS: c.Table.KeySchema, Cut: c.VS, LogStart: c.logStart, Next: next, Pin: c.pin}
	segs := make([][2][]byte, s.cfg.Segments)
	for i := range segs {
		b, e, err := s.store.SegmentRange(c.base, i, s.cfg.Segments)
		if err != nil {
			return err
		}
		segs[i] = [2][]byte{b, e}
	}
	return s.enqueue(tr, KindMaterializeBase, p, segs)
}

// ChangesTx starts, in tr, the job that writes into the new image, for
// every item changed by a write committed in [from, to), the last such
// change (DecodeChange), then enqueues next. Both cuts must be of the same
// table and base, and from pinned until the image is no longer read (the
// materialization stops when its pin is removed).
func (s *Service) ChangesTx(tr fdb.Transaction, from, to *Cut, image string, next Next) error {
	if from.Table.ID != to.Table.ID || from.base != to.base {
		return fmt.Errorf("backup: cuts of different tables or bases")
	}
	f := from.VS
	p := matParams{TableID: to.Table.ID, Base: to.base, Image: image, KS: to.Table.KeySchema, Cut: to.VS, From: &f, Next: next, Pin: from.pin}
	return s.enqueue(tr, KindMaterializeLog, p, shardRanges())
}

// changeAttr holds a change in a change image: {"n": new item or NULL,
// "t": record time in Unix milliseconds}, next to the key attributes.
const changeAttr = "\x00dynafdb.change"

func encodeChange(ks types.KeySchema, key, item types.Item, ms int64) types.Item {
	out := keyOnly(ks, key)
	ch := map[string]types.AV{"t": types.N(fmt.Sprint(ms))}
	if item == nil {
		ch["n"] = types.Null()
	} else {
		ch["n"] = types.M(item)
	}
	out[changeAttr] = types.M(ch)
	return out
}

// DecodeChange reads an item of a change image (ChangesTx): the key, the
// item after the last change (nil: deleted) and the time of that write in
// Unix milliseconds.
func DecodeChange(ks types.KeySchema, it types.Item) (key, item types.Item, ms int64, err error) {
	ch, ok := it[changeAttr]
	if !ok || ch.Kind != types.KindM {
		return nil, nil, 0, fmt.Errorf("backup: not a change item")
	}
	if n, ok := ch.M["n"]; ok && n.Kind == types.KindM {
		item = n.M
	}
	if t, ok := ch.M["t"]; ok {
		_, _ = fmt.Sscan(t.N, &ms)
	}
	return keyOnly(ks, it), item, ms, nil
}

// GetTx reads the item with key from image in tr (nil when absent).
func (s *FDBStore) GetTx(tr fdb.ReadTransaction, image string, ks types.KeySchema, key types.Item) (types.Item, error) {
	st, err := engine.ReadItem(tr, s.view(image, ks), key)
	return st.Item, err
}

// abandoned reports whether the pin of a materialization is gone (read
// with a conflict: a step racing with UnpinTx retries and sees it). Its
// image may have been dropped with it: nothing more is written.
func (s *Service) abandoned(tr fdb.Transaction, p matParams) (bool, error) {
	if p.Pin == "" {
		return false, nil
	}
	st, err := s.readPITR(tr, p.TableID)
	if err != nil {
		return false, err
	}
	if st == nil {
		return true, nil
	}
	_, ok := st.Pins[p.Pin]
	return !ok, nil
}

func (s *Service) materializeBaseStep(_ context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
	p, err := decode[matParams](task.Job)
	if err != nil {
		return jobs.Step{}, err
	}
	if gone, err := s.abandoned(tr, p); err != nil || gone {
		return jobs.Step{Done: gone}, err
	}
	begin := task.Begin
	if task.Cursor != nil {
		begin = task.Cursor
	}
	next, err := s.copyRange(tr, s.store.view(p.Base, p.KS), begin, task.End, func(item types.Item, size int) error {
		return s.store.PutTx(tr, p.Image, p.KS, item, size, true)
	})
	if err != nil {
		return jobs.Step{}, err
	}
	return jobs.Step{Cursor: next, Done: next == nil}, nil
}

func (s *Service) materializeBaseDone(_ context.Context, tr fdb.Transaction, j *jobs.Job) error {
	p, err := decode[matParams](j)
	if err != nil {
		return err
	}
	if gone, err := s.abandoned(tr, p); err != nil || gone {
		return err
	}
	return s.enqueue(tr, KindMaterializeLog, p, shardRanges())
}

func (s *Service) materializeLogStep(_ context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
	p, err := decode[matParams](task.Job)
	if err != nil {
		return jobs.Step{}, err
	}
	if gone, err := s.abandoned(tr, p); err != nil || gone {
		return jobs.Step{Done: gone}, err
	}
	sub := s.l.logShard(p.TableID, task.Index)
	start := vsKey(sub, p.LogStart)
	if p.From != nil {
		start = vsKey(sub, *p.From)
	}
	if task.Cursor != nil {
		start = task.Cursor
	}
	ents, more, err := readLog(tr.Snapshot(), sub, start, vsKey(sub, p.Cut), false, s.cfg.StepRecords, s.cfg.StepBytes)
	if err != nil {
		return jobs.Step{}, err
	}
	changes := ents
	if p.From != nil {
		// A record of PrepareLargeWrite (journal.go) changes nothing.
		changes = slices.DeleteFunc(slices.Clone(ents), func(e logEntry) bool {
			return e.Rec.HasOld && types.EqualItems(e.Rec.Old, e.Rec.New)
		})
	}
	last, err := lastPerKey(p.KS, changes, false)
	if err != nil {
		return jobs.Step{}, err
	}
	for _, e := range last {
		switch {
		case p.From != nil:
			ch := encodeChange(p.KS, e.Rec.Key, e.Rec.New, e.Rec.CreatedMs)
			err = s.store.PutTx(tr, p.Image, p.KS, ch, types.ItemSize(ch), false)
		case e.Rec.New == nil:
			err = s.store.DeleteTx(tr, p.Image, p.KS, e.Rec.Key)
		default:
			err = s.store.PutTx(tr, p.Image, p.KS, e.Rec.New, types.ItemSize(e.Rec.New), false)
		}
		if err != nil {
			return jobs.Step{}, err
		}
	}
	if !more || len(ents) == 0 {
		return jobs.Step{Done: true}, nil
	}
	return jobs.Step{Cursor: ents[len(ents)-1].End}, nil
}

func (s *Service) materializeLogDone(_ context.Context, tr fdb.Transaction, j *jobs.Job) error {
	p, err := decode[matParams](j)
	if err != nil {
		return err
	}
	if gone, err := s.abandoned(tr, p); err != nil || gone {
		return err
	}
	return s.enqueueNext(tr, p.Next)
}

// enqueueNext enqueues n (nothing for an empty kind).
func (s *Service) enqueueNext(tr fdb.Transaction, n Next) error {
	if n.Kind == "" {
		return nil
	}
	if s.cat.Jobs == nil {
		return fmt.Errorf("backup: no job queue (catalog.Jobs)")
	}
	var params any
	if len(n.Params) > 0 {
		params = n.Params
	}
	_, err := s.cat.Jobs.EnqueueTx(tr, n.Kind, params, n.Ranges)
	return err
}

// materializeFailed enqueues Next.Fail when a job of a materialization
// fails (jobs.Handler.OnFail), unless its pin is already gone.
func (s *Service) materializeFailed(_ context.Context, tr fdb.Transaction, j *jobs.Job, _ error) error {
	p, err := decode[matParams](j)
	if err != nil || p.Next.Fail == nil {
		return err
	}
	if gone, err := s.abandoned(tr, p); err != nil || gone {
		return err
	}
	return s.enqueueNext(tr, *p.Next.Fail)
}

func (s *Service) registerMaterialize(reg *jobs.Registry) {
	reg.Register(KindMaterializeBase, jobs.Handler{Step: s.materializeBaseStep, OnComplete: s.materializeBaseDone, OnFail: s.materializeFailed})
	reg.Register(KindMaterializeLog, jobs.Handler{Step: s.materializeLogStep, OnComplete: s.materializeLogDone, OnFail: s.materializeFailed})
}
