package migrate

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/backup"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/placement"
	"github.com/qneyrat/dynafdb/internal/streams"
	"github.com/qneyrat/dynafdb/internal/txn"
)

// Hook points (Config.Hook), in the order a move reaches them.
const (
	PointStarted   = "started"   // journal on and copy queued, before COPYING is recorded
	PointCopied    = "copied"    // copy job done, before the first round is queued
	PointRound     = "round"     // a round done, before the next one (or the fence)
	PointMoving    = "moving"    // directory MOVING, before the source is fenced
	PointFenced    = "fenced"    // source fenced, before the drain
	PointDrained   = "drained"   // journal, stream records and tokens copied, before publishing
	PointPublished = "published" // target published, before the directory names it
)

var (
	errLeaseLost = errors.New("migrate: move driven by another supervisor")
	errWait      = errors.New("migrate: waiting")
	errDeferred  = errors.New("migrate: deferred")
)

func (m *Migrator) hook(point string, r *Record) error {
	if m.cfg.Hook == nil {
		return nil
	}
	return m.cfg.Hook(point, r)
}

func (m *Migrator) nowMs() int64 { return m.cfg.Now().UnixMilli() }

// claim takes (or renews) the lease of move r.
func (m *Migrator) claim(ctx context.Context, r *Record) (*Record, error) {
	now := m.nowMs()
	return m.ctl.update(ctx, r.Table, r.ID, func(cur *Record) error {
		if cur.Owner != "" && cur.Owner != m.cfg.Owner && cur.LeaseMs > now {
			return errLeaseLost
		}
		cur.Owner, cur.LeaseMs = m.cfg.Owner, now+m.cfg.Lease.Milliseconds()
		return nil
	})
}

// save changes the record of move r under this supervisor's lease (fn
// modifies the current record; fields fn leaves alone, such as
// AbortRequested, keep their stored value).
func (m *Migrator) save(ctx context.Context, r *Record, fn func(cur *Record)) (*Record, error) {
	now := m.nowMs()
	return m.ctl.update(ctx, r.Table, r.ID, func(cur *Record) error {
		if cur.Owner != m.cfg.Owner {
			return errLeaseLost
		}
		fn(cur)
		cur.LeaseMs = now + m.cfg.Lease.Milliseconds()
		return nil
	})
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// drive runs move r until it ends, it is deferred, or this supervisor
// loses it. A heartbeat renews the lease meanwhile (a long drain must not
// let another supervisor take the move over and restart it); losing the
// lease stops the drive.
func (m *Migrator) drive(ctx context.Context, r *Record) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	table, id := r.Table, r.ID
	go func() {
		t := time.NewTicker(m.cfg.Lease / 3)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
			now := m.nowMs()
			_, err := m.ctl.update(ctx, table, id, func(cur *Record) error {
				if cur.Owner != m.cfg.Owner {
					return errLeaseLost
				}
				cur.LeaseMs = now + m.cfg.Lease.Milliseconds()
				return nil
			})
			if errors.Is(err, errLeaseLost) || errors.Is(err, errLost) {
				cancel()
				return
			}
		}
	}()
	for {
		var err error
		if r, err = m.claim(ctx, r); err != nil {
			return err
		}
		if Terminal(r.State) {
			return nil
		}
		if r.AbortRequested && r.State != StatePublished {
			err = m.abort(ctx, r, "")
		} else {
			switch r.State {
			case StateRequested:
				err = m.begin(ctx, r)
			case StateCopying:
				err = m.afterCopy(ctx, r)
			case StateCatchup:
				err = m.afterRound(ctx, r)
			case StateFencing:
				err = m.fence(ctx, r)
			case StatePublished:
				err = m.finish(ctx, r)
			default:
				return fmt.Errorf("migrate: move %s in unknown state %q", r.ID, r.State)
			}
		}
		var rf *refusal
		switch {
		case err == nil:
		case errors.Is(err, errWait):
			if !sleepCtx(ctx, m.cfg.Poll) {
				return ctx.Err()
			}
		case errors.Is(err, errDeferred):
			return nil
		case errors.As(err, &rf):
			m.log.Info("migrate: move refused or failed, rolling back", "table", r.Table, "id", r.ID, "state", r.State, "reason", rf.msg)
			if aerr := m.abort(ctx, r, rf.msg); aerr != nil {
				return aerr
			}
		default:
			return err
		}
	}
}

// ---- REQUESTED: checks, journal on, copy queued.

func (m *Migrator) begin(ctx context.Context, r *Record) error {
	to := m.cells[r.To]
	if to == nil {
		return refuse("unknown cell %q", r.To)
	}
	e, err := m.dir.Get(ctx, r.Table)
	if err != nil {
		return err
	}
	if e == nil {
		return refuse(MsgNotFound)
	}
	if e.State == placement.StateMoving {
		// No move of the table is in progress (this record is the
		// table's only one): a stale MOVING left by a supervisor that
		// died after an abort. Repair it when the source holds the table.
		if e, err = m.repairMoving(ctx, r, e); err != nil {
			return err
		}
	}
	if e.Cell == r.To {
		return refuse(MsgSameCell, r.To)
	}
	from := m.cells[e.Cell]
	if from == nil {
		return refuse("cell %q of the table is not served by this process", e.Cell)
	}
	type srcState struct {
		t  *catalog.Table
		ms backup.MoveState
	}
	ss, err := fdbx.Read(ctx, from.db, func(tr fdb.ReadTransaction) (srcState, error) {
		t, err := from.cat.Lookup(tr, r.Table)
		if err != nil || t == nil {
			return srcState{}, err
		}
		ms, err := from.srv.Backup().MoveStateTx(tr, t, r.ID)
		return srcState{t, ms}, err
	})
	if err != nil {
		return err
	}
	t := ss.t
	if t == nil {
		return refuse(MsgNotFound)
	}
	if why := movable(t); why != "" {
		return refuse("%s", why)
	}
	if x, err := extOf(t); err != nil {
		return err
	} else if x != nil && x.ID != r.ID {
		return refuse(MsgOtherMove)
	}
	if ss.ms.Busy != "" {
		return refuse("%s", ss.ms.Busy)
	}
	if err := m.reclaim(ctx, r, to, t); err != nil {
		return err
	}
	if r, err = m.save(ctx, r, func(cur *Record) {
		cur.TableID, cur.From, cur.Epoch, cur.Schema = t.ID, e.Cell, e.Epoch, schemaOf(t)
		cur.StartedMs, cur.NotBeforeMs = m.nowMs(), 0
	}); err != nil {
		return err
	}

	// Source: the journal on, with the move's mark (one transaction:
	// every change after its commit is journaled).
	if _, err := fdbx.Run(ctx, from.db, func(tr fdb.Transaction) (struct{}, error) {
		cur, err := from.cat.ReadForUpdate(tr, r.Table)
		if err != nil {
			return struct{}{}, err
		}
		if cur == nil || cur.ID != r.TableID {
			return struct{}{}, refuse(MsgGone)
		}
		if x, err := extOf(cur); err != nil {
			return struct{}{}, err
		} else if x != nil {
			if x.ID == r.ID {
				return struct{}{}, nil // our own commit, replayed
			}
			return struct{}{}, refuse(MsgOtherMove)
		}
		if why := movable(cur); why != "" {
			return struct{}{}, refuse("%s", why)
		}
		if schemaOf(cur) != r.Schema {
			return struct{}{}, refuse(MsgSchemaChanged)
		}
		ms, err := from.srv.Backup().MoveStateTx(tr, cur, r.ID)
		if err != nil {
			return struct{}{}, err
		}
		if ms.Busy != "" {
			return struct{}{}, refuse("%s", ms.Busy)
		}
		nt := cur.Clone()
		if err := nt.SetExt(ExtName, Ext{ID: r.ID, To: r.To}); err != nil {
			return struct{}{}, err
		}
		if err := from.srv.Backup().TapTx(tr, nt, r.ID); err != nil {
			return struct{}{}, err
		}
		return struct{}{}, from.cat.Save(tr, nt)
	}); err != nil {
		return err
	}

	// Target: the hidden table (prefix, records directory, Inbound) and
	// the copy job, once.
	job, err := fdbx.Run(ctx, to.db, func(tr fdb.Transaction) (string, error) {
		in, err := to.inbound(tr, r.TableID)
		if err != nil {
			return "", err
		}
		if in != nil {
			if in.ID == r.ID {
				return in.CopyJob, nil
			}
			return "", refuse(MsgOtherMove)
		}
		prefix, err := to.cat.AllocPrefixTx(tr, r.TableID)
		if err != nil {
			return "", err
		}
		recs, err := to.streams.AllocRecordsTx(tr, r.TableID)
		if err != nil {
			return "", err
		}
		segs := make([][2][]byte, m.cfg.Segments)
		for i := range segs {
			b, e, err := keys.SegmentRange(t.Prefix, i, m.cfg.Segments)
			if err != nil {
				return "", err
			}
			segs[i] = [2][]byte{b, e}
		}
		job, err := to.queue.EnqueueTx(tr, KindCopy, copyParams{ID: r.ID, Table: r.Table, TableID: r.TableID, From: r.From}, segs)
		if err != nil {
			return "", err
		}
		in = &Inbound{ID: r.ID, Name: r.Table, From: r.From, State: inCopying, Prefix: prefix, Records: recs,
			SrcPrefix: t.Prefix, Desc: copyDesc(t, prefix), CopyJob: job}
		return job, putJSON(tr, to.inKey(r.TableID), in)
	})
	if err != nil {
		return err
	}
	if err := m.hook(PointStarted, r); err != nil {
		return err
	}
	_, err = m.save(ctx, r, func(cur *Record) { cur.State, cur.CopyJob = StateCopying, job })
	return err
}

// repairMoving sets back to BOUND a MOVING entry that no move explains,
// when its cell still holds the table unfenced.
func (m *Migrator) repairMoving(ctx context.Context, r *Record, e *placement.Entry) (*placement.Entry, error) {
	from := m.cells[e.Cell]
	if from == nil {
		return nil, refuse(MsgOtherMove)
	}
	held, err := fdbx.Read(ctx, from.db, func(tr fdb.ReadTransaction) (bool, error) {
		t, err := from.cat.Lookup(tr, r.Table)
		if err != nil || t == nil {
			return false, err
		}
		o, err := from.outbound(tr, t.ID)
		return o == nil || o.State != outFenced, err
	})
	if err != nil {
		return nil, err
	}
	if !held {
		return nil, refuse(MsgOtherMove)
	}
	m.log.Warn("migrate: stale MOVING directory entry repaired", "table", r.Table, "cell", e.Cell, "to", e.To)
	return m.dir.Update(ctx, r.Table, func(cur *placement.Entry, _ int64) (*placement.Entry, error) {
		if cur != nil && cur.State == placement.StateMoving && cur.Cell == e.Cell && cur.Epoch == e.Epoch {
			cur.State, cur.To = placement.StateBound, ""
		}
		return cur, nil
	})
}

// reclaim clears, in the target, the remnant of an earlier stay of the
// table (it moved away from there): at once when it is older than
// ReclaimAfter, else the move is deferred until then.
func (m *Migrator) reclaim(ctx context.Context, r *Record, to *cell, t *catalog.Table) error {
	type st struct {
		prefix bool
		in     *Inbound
		out    *Outbound
	}
	s, err := fdbx.Read(ctx, to.db, func(tr fdb.ReadTransaction) (st, error) {
		var s st
		var err error
		if s.prefix, err = to.cat.PrefixExists(tr, t.ID); err != nil {
			return s, err
		}
		if s.in, err = to.inbound(tr, t.ID); err != nil {
			return s, err
		}
		s.out, err = to.outbound(tr, t.ID)
		return s, err
	})
	if err != nil {
		return err
	}
	if s.in != nil && s.in.ID != r.ID {
		if s.in.State != inAborted {
			return refuse(MsgOtherMove)
		}
		if err := m.clearInbound(ctx, to, r.Table, t.ID, s.in.ID); err != nil {
			return err
		}
		return m.reclaim(ctx, r, to, t)
	}
	if s.in != nil || (!s.prefix && s.out == nil) {
		return nil
	}
	if s.out == nil || s.out.State != outMovedAway {
		return refuse(MsgRemnant, r.To)
	}
	if wait := s.out.MovedMs + m.cfg.ReclaimAfter.Milliseconds(); wait > m.nowMs() {
		if _, err := m.save(ctx, r, func(cur *Record) { cur.NotBeforeMs = wait }); err != nil {
			return err
		}
		return errDeferred
	}
	done, err := fdbx.Run(ctx, to.db, func(tr fdb.Transaction) (bool, error) {
		o, err := to.outbound(tr, t.ID)
		if err != nil || o == nil {
			return o == nil, err
		}
		return m.cleanupTx(to, tr, t.ID, o)
	})
	if err != nil {
		return err
	}
	if !done {
		if _, err := m.save(ctx, r, func(cur *Record) { cur.NotBeforeMs = m.nowMs() + m.cfg.Lease.Milliseconds() }); err != nil {
			return err
		}
		return errDeferred
	}
	return nil
}

// ---- COPYING, CATCHUP: copy job, then rounds of journal replay.

// jobDone reports whether job id of cell c is done, errWait while it
// runs, a refusal when it failed or was aborted.
func jobDone(ctx context.Context, c *cell, id string) (*jobs.Job, error) {
	j, err := c.queue.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if j == nil {
		return nil, refuse("job %s of the move is gone", id)
	}
	switch j.Status {
	case jobs.StatusDone:
		return j, nil
	case jobs.StatusPending:
		return nil, errWait
	default:
		return nil, refuse("job %s (%s) ended %s: %s", id, j.Kind, j.Status, j.Error)
	}
}

func (m *Migrator) afterCopy(ctx context.Context, r *Record) error {
	from, to := m.cells[r.From], m.cells[r.To]
	if _, err := jobDone(ctx, to, r.CopyJob); err != nil {
		return err
	}
	st, err := sumTasks(ctx, to.queue, r.CopyJob)
	if err != nil {
		return err
	}
	if err := m.hook(PointCopied, r); err != nil {
		return err
	}
	type tap struct {
		vs keys.Versionstamp
		ok bool
	}
	j0, err := fdbx.Read(ctx, from.db, func(tr fdb.ReadTransaction) (tap, error) {
		vs, ok, err := from.srv.Backup().TapStart(tr, r.TableID, r.ID)
		return tap{vs, ok}, err
	})
	if err != nil {
		return err
	}
	if !j0.ok {
		return refuse(MsgGone)
	}
	return m.nextRound(ctx, r, j0.vs, nil, func(cur *Record) {
		cur.CopiedMs, cur.Items, cur.Bytes = m.nowMs(), st.Items, st.Bytes
	})
}

// nextRound queues catch-up round r.Round+1 from begin to the source's
// current version (once: a round already queued is found again in the
// Inbound record), and records it with done (the round that ended, if
// any) and set.
func (m *Migrator) nextRound(ctx context.Context, r *Record, begin keys.Versionstamp, done *Round, set func(*Record)) error {
	from, to := m.cells[r.From], m.cells[r.To]
	rv, err := fdbx.Read(ctx, from.db, func(tr fdb.ReadTransaction) (int64, error) { return tr.GetReadVersion().Get() })
	if err != nil {
		return err
	}
	end := versionVS(rv)
	round := r.Round + 1
	job, err := fdbx.Run(ctx, to.db, func(tr fdb.Transaction) (string, error) {
		in, err := to.inbound(tr, r.TableID)
		if err != nil {
			return "", err
		}
		if in == nil || in.ID != r.ID || in.State != inCopying {
			return "", refuse(MsgGone)
		}
		if in.Round >= round {
			return in.RoundJob, nil
		}
		job, err := to.queue.EnqueueTx(tr, KindCatchup, roundParams{ID: r.ID, Table: r.Table, TableID: r.TableID, From: r.From, Round: round, Begin: begin, End: end}, shardTasks())
		if err != nil {
			return "", err
		}
		in.Round, in.RoundJob = round, job
		return job, putJSON(tr, to.inKey(r.TableID), in)
	})
	if err != nil {
		return err
	}
	j, err := to.queue.Get(ctx, job)
	if err != nil {
		return err
	}
	p, err := decodeParams[roundParams](j)
	if err != nil {
		return err
	}
	_, err = m.save(ctx, r, func(cur *Record) {
		if set != nil {
			set(cur)
		}
		if done != nil && len(cur.Rounds) < round-1 {
			cur.Rounds = append(cur.Rounds, *done)
		}
		cur.State, cur.Round, cur.RoundJob, cur.RoundFrom, cur.RoundTo = StateCatchup, round, job, p.Begin, p.End
	})
	return err
}

func shardTasks() [][2][]byte {
	out := make([][2][]byte, backup.LogShards)
	for i := range out {
		out[i] = [2][]byte{{byte(i)}, {byte(i)}}
	}
	return out
}

// versionVS is the smallest versionstamp of a commit after read version
// v: the journal records before it were committed at or before v.
func versionVS(v int64) keys.Versionstamp {
	var vs keys.Versionstamp
	binary.BigEndian.PutUint64(vs[:8], uint64(v)+1)
	return vs
}

func (m *Migrator) afterRound(ctx context.Context, r *Record) error {
	to := m.cells[r.To]
	j, err := jobDone(ctx, to, r.RoundJob)
	if err != nil {
		return err
	}
	st, err := sumTasks(ctx, to.queue, r.RoundJob)
	if err != nil {
		return err
	}
	done := Round{Records: st.Items, Ms: j.Ended.Sub(j.Created).Milliseconds()}
	if err := m.hook(PointRound, r); err != nil {
		return err
	}
	// The stream records written so far follow while the source still
	// serves (the fence copies only what is left).
	sb, err := m.copyStreams(ctx, r, m.cells[r.From], to, nil, m.copyingCheck(to, r))
	if err != nil {
		return err
	}
	if st.Items > m.cfg.LagRecords && r.Round < m.cfg.MaxRounds {
		return m.nextRound(ctx, r, r.RoundTo, &done, func(cur *Record) { cur.StreamBytes += sb })
	}
	_, err = m.save(ctx, r, func(cur *Record) {
		if len(cur.Rounds) < r.Round {
			cur.Rounds = append(cur.Rounds, done)
		}
		cur.StreamBytes += sb
		cur.State = StateFencing
	})
	return err
}

// copyingCheck is the check of target writes made while copying: the
// move is still copying there.
func (m *Migrator) copyingCheck(to *cell, r *Record) func(fdb.Transaction) error {
	return func(tr fdb.Transaction) error {
		in, err := to.inbound(tr, r.TableID)
		if err != nil {
			return err
		}
		if in == nil || in.ID != r.ID || in.State != inCopying {
			return errLost
		}
		return nil
	}
}

// drainCheck is the check of target writes made while draining: this
// supervisor holds the drain token.
func (m *Migrator) drainCheck(to *cell, r *Record, token string) func(fdb.Transaction) error {
	return func(tr fdb.Transaction) error {
		in, err := to.inbound(tr, r.TableID)
		if err != nil {
			return err
		}
		if in == nil || in.ID != r.ID || in.State != inDraining || in.Token != token {
			return errLost
		}
		return nil
	}
}

// copyStreams copies the stream records the target does not have yet,
// shard by shard (records are immutable: a shard's copy resumes after the
// last key the target holds). desc is the source descriptor (nil: read
// it).
func (m *Migrator) copyStreams(ctx context.Context, r *Record, from, to *cell, desc *catalog.Table, check func(fdb.Transaction) error) (int64, error) {
	if desc == nil {
		t, err := fdbx.Read(ctx, from.db, func(tr fdb.ReadTransaction) (*catalog.Table, error) { return from.cat.Lookup(tr, r.Table) })
		if err != nil {
			return 0, err
		}
		if t == nil || t.ID != r.TableID {
			return 0, nil // fenced, or gone: the fence copies the rest
		}
		desc = t
	}
	src, ok, err := streams.RecordsPrefix(desc)
	if err != nil || !ok || src == nil {
		return 0, err
	}
	in, err := fdbx.Read(ctx, to.db, func(tr fdb.ReadTransaction) (*Inbound, error) { return to.inbound(tr, r.TableID) })
	if err != nil {
		return 0, err
	}
	if in == nil || in.ID != r.ID {
		return 0, errLost
	}
	dst := in.Records
	shards, err := streams.Shards(desc)
	if err != nil {
		return 0, err
	}
	var total int64
	for _, sh := range shards {
		sb, se := streams.ShardRange(src, sh)
		db, de := streams.ShardRange(dst, sh)
		last, err := fdbx.Read(ctx, to.db, func(tr fdb.ReadTransaction) ([]byte, error) {
			kvs, err := tr.GetRange(fdb.KeyRange{Begin: fdb.Key(db), End: fdb.Key(de)}, fdb.RangeOptions{Limit: 1, Reverse: true}).GetSliceWithError()
			if err != nil || len(kvs) == 0 {
				return nil, err
			}
			return kvs[0].Key, nil
		})
		if err != nil {
			return total, err
		}
		begin := sb
		if last != nil {
			begin = append(append(append([]byte(nil), src...), last[len(dst):]...), 0)
		}
		for {
			kvs, more, err := readPage(ctx, from.db, begin, se, 1<<20, 2000)
			if err != nil {
				return total, err
			}
			if len(kvs) > 0 {
				if _, err := fdbx.Run(ctx, to.db, func(tr fdb.Transaction) (struct{}, error) {
					if err := check(tr); err != nil {
						return struct{}{}, err
					}
					for _, kv := range kvs {
						tr.Set(fdb.Key(append(append([]byte(nil), dst...), kv.Key[len(src):]...)), kv.Value)
					}
					return struct{}{}, nil
				}); err != nil {
					return total, err
				}
				for _, kv := range kvs {
					total += int64(len(kv.Key) + len(kv.Value))
				}
				begin = append(append([]byte(nil), kvs[len(kvs)-1].Key...), 0)
			}
			if !more {
				break
			}
		}
	}
	return total, nil
}

// readPage reads raw key-values of [begin, end) (snapshot) up to about
// maxBytes or limit pairs; more reports whether the range has more.
func readPage(ctx context.Context, db *fdbx.DB, begin, end []byte, maxBytes, limit int) ([]fdb.KeyValue, bool, error) {
	type page struct {
		kvs  []fdb.KeyValue
		more bool
	}
	p, err := fdbx.Read(ctx, db, func(tr fdb.ReadTransaction) (page, error) {
		var p page
		it := tr.Snapshot().GetRange(fdb.KeyRange{Begin: fdb.Key(begin), End: fdb.Key(end)}, fdb.RangeOptions{Mode: fdb.StreamingModeIterator}).Iterator()
		n := 0
		for it.Advance() {
			kv, err := it.Get()
			if err != nil {
				return p, err
			}
			if len(p.kvs) >= limit || n >= maxBytes {
				p.more = true
				break
			}
			p.kvs = append(p.kvs, kv)
			n += len(kv.Key) + len(kv.Value)
		}
		return p, nil
	})
	return p.kvs, p.more, err
}

// ---- FENCING: directory MOVING, fence, drain, copies, publish.

func (m *Migrator) fence(ctx context.Context, r *Record) error {
	from, to := m.cells[r.From], m.cells[r.To]
	token := m.cfg.Owner + "/" + r.ID
	// The drain token: from now on only this supervisor writes the target.
	in, err := fdbx.Run(ctx, to.db, func(tr fdb.Transaction) (*Inbound, error) {
		in, err := to.inbound(tr, r.TableID)
		if err != nil {
			return nil, err
		}
		if in == nil || in.ID != r.ID || in.State == inAborted {
			return nil, refuse(MsgGone)
		}
		if in.State == inPublished || in.Token == token {
			return in, nil
		}
		in.State, in.Token = inDraining, token
		return in, putJSON(tr, to.inKey(r.TableID), in)
	})
	if err != nil {
		return err
	}
	if in.State == inPublished {
		_, err := m.save(ctx, r, func(cur *Record) { cur.State = StatePublished })
		return err
	}

	// 1. Directory: MOVING (the router then waits for the move when the
	// source refuses the table). Its read version is the new epoch.
	var rv int64
	if _, err := m.dir.Update(ctx, r.Table, func(cur *placement.Entry, v int64) (*placement.Entry, error) {
		rv = v
		switch {
		case cur == nil:
			return nil, refuse(MsgDirectory)
		case cur.State == placement.StateMoving && cur.Cell == r.From && cur.To == r.To:
			return cur, nil
		case cur.State != placement.StateBound || cur.Cell != r.From || cur.Epoch != r.Epoch:
			return nil, refuse(MsgDirectory)
		}
		cur.State, cur.To = placement.StateMoving, r.To
		return cur, nil
	}); err != nil {
		return err
	}
	if r.NewEpoch == 0 {
		if r, err = m.save(ctx, r, func(cur *Record) { cur.NewEpoch = rv }); err != nil {
			return err
		}
	}
	if err := m.hook(PointMoving, r); err != nil {
		return err
	}

	// 2. Source: the fence (descriptor out of the catalog, binding
	// tombstoned, Outbound with the descriptor, fence versionstamp).
	fenced, err := fdbx.Run(ctx, from.db, func(tr fdb.Transaction) (bool, error) {
		o, err := from.outbound(tr, r.TableID)
		if err != nil {
			return false, err
		}
		if o != nil && o.ID == r.ID {
			return false, nil
		}
		cur, err := from.cat.ReadForUpdate(tr, r.Table)
		if err != nil {
			return false, err
		}
		if cur == nil || cur.ID != r.TableID {
			return false, refuse(MsgGone)
		}
		if x, err := extOf(cur); err != nil {
			return false, err
		} else if x == nil || x.ID != r.ID {
			return false, refuse(MsgGone)
		}
		if why := movable(cur); why != "" {
			return false, refuse("%s", why)
		}
		if schemaOf(cur) != r.Schema {
			return false, refuse(MsgSchemaChanged)
		}
		ms, err := from.srv.Backup().MoveStateTx(tr, cur, r.ID)
		if err != nil {
			return false, err
		}
		if ms.Busy != "" {
			return false, refuse("%s", ms.Busy)
		}
		if _, err := from.cat.FenceTx(tr, r.Table, r.TableID); err != nil {
			return false, err
		}
		if err := from.binder.TombstoneTx(tr, r.Table, r.Epoch, r.To); err != nil {
			return false, err
		}
		from.setFenceVS(tr, r.TableID)
		tr.Clear(from.inKey(r.TableID)) // the record of the move that brought it here, if any
		return true, putJSON(tr, from.outKey(r.TableID), &Outbound{ID: r.ID, Name: r.Table, To: r.To, State: outFenced, Desc: cur, PITR: ms.PITR, Days: ms.Days})
	})
	if err != nil {
		return err
	}
	if fenced || r.FencedMs == 0 {
		if r, err = m.save(ctx, r, func(cur *Record) { cur.FencedMs = m.nowMs() }); err != nil {
			return err
		}
	}
	if err := m.hook(PointFenced, r); err != nil {
		return err
	}
	type fenceState struct {
		out *Outbound
		vs  keys.Versionstamp
	}
	fs, err := fdbx.Read(ctx, from.db, func(tr fdb.ReadTransaction) (fenceState, error) {
		o, err := from.outbound(tr, r.TableID)
		if err != nil || o == nil {
			return fenceState{}, err
		}
		vs, ok, err := from.fenceVS(tr, r.TableID)
		if err == nil && !ok {
			err = fmt.Errorf("migrate: fence of %s without versionstamp", r.Table)
		}
		return fenceState{o, vs}, err
	})
	if err != nil {
		return err
	}
	if fs.out == nil || fs.out.ID != r.ID {
		return refuse(MsgGone)
	}
	check := m.drainCheck(to, r, token)

	// 3. Drain the journal to the fence, every shard at once.
	drained, err := m.drain(ctx, r, from, to, in, fs.vs, check)
	if err != nil {
		return err
	}
	// 4. Stream records, boundaries and signing key; tokens.
	sb, err := m.copyStreams(ctx, r, from, to, fs.out.Desc, check)
	if err != nil {
		return err
	}
	type streamState struct {
		entries []streams.StoreEntry
	}
	ss, err := fdbx.Read(ctx, from.db, func(tr fdb.ReadTransaction) (streamState, error) {
		e, err := from.streams.StoreEntriesTx(tr, r.TableID)
		return streamState{e}, err
	})
	if err != nil {
		return err
	}
	key, err := from.streams.SigningKey(ctx)
	if err != nil {
		return err
	}
	ntok, err := m.copyTokens(ctx, r, from, to, check)
	if err != nil {
		return err
	}
	if err := m.hook(PointDrained, r); err != nil {
		return err
	}

	// 5. Publish in the target: binding under the new epoch, descriptor
	// under its name, stream state moved, PITR enabled again.
	if _, err := fdbx.Run(ctx, to.db, func(tr fdb.Transaction) (struct{}, error) {
		in, err := to.inbound(tr, r.TableID)
		if err != nil {
			return struct{}{}, err
		}
		if in != nil && in.ID == r.ID && in.State == inPublished {
			return struct{}{}, nil
		}
		if err := check(tr); err != nil {
			return struct{}{}, err
		}
		if err := to.binder.EnsureTx(tr, r.Table, r.NewEpoch); err != nil {
			return struct{}{}, err
		}
		t := finalDesc(fs.out.Desc, in)
		to.streams.PutStoreEntriesTx(tr, ss.entries)
		if err := to.streams.MoveInTx(tr, t, in.Records, fs.vs); err != nil {
			return struct{}{}, err
		}
		to.streams.AcceptKeyTx(tr, key)
		pt, err := to.cat.PublishTx(tr, t)
		if err != nil {
			return struct{}{}, err
		}
		if fs.out.PITR {
			if err := to.srv.Backup().EnablePITRTx(tr, pt, fs.out.Days); err != nil {
				return struct{}{}, err
			}
		}
		in.State, in.Token = inPublished, ""
		return struct{}{}, putJSON(tr, to.inKey(r.TableID), in)
	}); err != nil {
		return err
	}
	if r, err = m.save(ctx, r, func(cur *Record) {
		cur.State, cur.PublishedMs = StatePublished, m.nowMs()
		if cur.FencedMs > 0 {
			cur.FenceMs = cur.PublishedMs - cur.FencedMs
		}
		cur.Drained, cur.Tokens, cur.StreamBytes = drained, ntok, cur.StreamBytes+sb
	}); err != nil {
		return err
	}
	return m.hook(PointPublished, r)
}

// drain replays the journal from the last round's end to the fence into
// the target, the shards in parallel.
func (m *Migrator) drain(ctx context.Context, r *Record, from, to *cell, in *Inbound, end keys.Versionstamp, check func(fdb.Transaction) error) (int64, error) {
	bs := from.srv.Backup()
	var (
		total atomic.Int64
		wg    sync.WaitGroup
		mu    sync.Mutex
		first error
	)
	for shard := 0; shard < backup.LogShards; shard++ {
		wg.Add(1)
		go func(shard int) {
			defer wg.Done()
			begin := bs.JournalKey(r.TableID, shard, r.RoundTo)
			for {
				type page struct {
					ch   []backup.Change
					next []byte
					more bool
				}
				pg, err := fdbx.Read(ctx, from.db, func(rt fdb.ReadTransaction) (page, error) {
					ch, next, more, err := bs.ReadJournal(rt.Snapshot(), r.TableID, shard, begin, end, m.cfg.StepRecords, m.cfg.StepBytes)
					return page{ch, next, more}, err
				})
				if err == nil && len(pg.ch) > 0 {
					_, err = fdbx.Run(ctx, to.db, func(tr fdb.Transaction) (struct{}, error) {
						if err := check(tr); err != nil {
							return struct{}{}, err
						}
						return struct{}{}, to.srv.Backup().ApplyChangesTx(ctx, m.moveTx(tr), in.Desc, pg.ch)
					})
					total.Add(int64(len(pg.ch)))
				}
				if err != nil {
					mu.Lock()
					if first == nil {
						first = err
					}
					mu.Unlock()
					return
				}
				if !pg.more {
					return
				}
				begin = pg.next
			}
		}(shard)
	}
	wg.Wait()
	return total.Load(), first
}

// copyTokens copies the ClientRequestToken records of the table's
// transactions (txn.TokensOf) into the target.
func (m *Migrator) copyTokens(ctx context.Context, r *Record, from, to *cell, check func(fdb.Transaction) error) (int64, error) {
	begin, _ := from.txn.TokensRange()
	var n int64
	for begin != nil {
		type page struct {
			recs []txn.TokenRecord
			next []byte
		}
		pg, err := fdbx.Read(ctx, from.db, func(tr fdb.ReadTransaction) (page, error) {
			recs, next, err := from.txn.TokensOf(tr.Snapshot(), r.Table, begin, 1000)
			return page{recs, next}, err
		})
		if err != nil {
			return n, err
		}
		if len(pg.recs) > 0 {
			if _, err := fdbx.Run(ctx, to.db, func(tr fdb.Transaction) (struct{}, error) {
				if err := check(tr); err != nil {
					return struct{}{}, err
				}
				return struct{}{}, to.txn.PutTokensTx(tr, pg.recs)
			}); err != nil {
				return n, err
			}
			n += int64(len(pg.recs))
		}
		begin = pg.next
	}
	return n, nil
}

// ---- PUBLISHED: directory, source finished.

func (m *Migrator) finish(ctx context.Context, r *Record) error {
	from := m.cells[r.From]
	if _, err := m.dir.Update(ctx, r.Table, func(cur *placement.Entry, _ int64) (*placement.Entry, error) {
		if cur != nil && cur.State == placement.StateBound && cur.Cell == r.To && cur.Epoch == r.NewEpoch {
			return cur, nil // switched already
		}
		if cur == nil || cur.State != placement.StateMoving || cur.Cell != r.From || cur.To != r.To {
			// Not reachable by the protocol (the target serves the table,
			// creations were refused while MOVING): say it, and switch.
			m.log.Error("migrate: unexpected directory entry at the switch", "table", r.Table, "entry", cur, "to", r.To)
		}
		e := &placement.Entry{Cell: r.To, Epoch: r.NewEpoch, State: placement.StateBound}
		if cur != nil {
			e.Group, e.Pinned, e.Token = cur.Group, cur.Pinned, cur.Token
		}
		return e, nil
	}); err != nil {
		return err
	}
	m.router.Invalidate(r.Table)
	switched := m.nowMs()
	if _, err := fdbx.Run(ctx, from.db, func(tr fdb.Transaction) (struct{}, error) {
		o, err := from.outbound(tr, r.TableID)
		if err != nil || o == nil || o.ID != r.ID {
			return struct{}{}, err
		}
		if o.State == outFenced {
			o.State, o.MovedMs = outMovedAway, switched
			if err := putJSON(tr, from.outKey(r.TableID), o); err != nil {
				return struct{}{}, err
			}
		}
		return struct{}{}, from.srv.Backup().UntapTx(tr, nil, r.TableID, r.ID)
	}); err != nil {
		return err
	}
	_, err := m.save(ctx, r, func(cur *Record) {
		cur.State, cur.EndedMs = StateDone, switched
		if cur.PublishedMs > 0 {
			cur.SwitchMs = switched - cur.PublishedMs
		}
		if cur.AbortRequested {
			cur.AbortRequested = false
			cur.Error = "abort refused: the table was already published in cell " + r.To
		}
		cur.Owner, cur.LeaseMs = "", 0
	})
	return err
}

// ---- Abort: roll back from any state before PUBLISHED.

func (m *Migrator) abort(ctx context.Context, r *Record, reason string) error {
	from, to := m.cells[r.From], m.cells[r.To]
	if r.TableID != "" && to != nil {
		in, err := fdbx.Run(ctx, to.db, func(tr fdb.Transaction) (*Inbound, error) {
			in, err := to.inbound(tr, r.TableID)
			if err != nil || in == nil || in.ID != r.ID {
				return nil, err
			}
			if in.State == inPublished {
				return in, nil
			}
			in.State, in.Token = inAborted, ""
			return in, putJSON(tr, to.inKey(r.TableID), in)
		})
		if err != nil {
			return err
		}
		if in != nil && in.State == inPublished {
			// Too late: the target serves the table. Finish the move.
			_, err := m.save(ctx, r, func(cur *Record) { cur.State = StatePublished })
			return err
		}
		if in != nil {
			for _, j := range []string{in.CopyJob, in.RoundJob} {
				if j != "" {
					_, _ = to.queue.Abort(ctx, j, "move aborted")
				}
			}
		}
	}
	if r.TableID != "" && from != nil {
		ev, err := fdbx.Read(ctx, m.dir.DB(), func(tr fdb.ReadTransaction) (int64, error) { return tr.GetReadVersion().Get() })
		if err != nil {
			return err
		}
		// One source transaction whatever the step: a fence committed by
		// a slower supervisor is either seen here (and undone) or refused
		// later (the descriptor no longer carries the move).
		unfenced, err := fdbx.Run(ctx, from.db, func(tr fdb.Transaction) (bool, error) {
			o, err := from.outbound(tr, r.TableID)
			if err != nil {
				return false, err
			}
			if o != nil && o.ID == r.ID {
				if err := from.binder.EnsureTx(tr, r.Table, ev); err != nil {
					return false, err
				}
				t := o.Desc.Clone()
				delete(t.Ext, ExtName)
				delete(t.Ext, placement.ExtName)
				if err := from.srv.Backup().UntapTx(tr, t, r.TableID, r.ID); err != nil {
					return false, err
				}
				if _, err := from.cat.PublishTx(tr, t); err != nil {
					return false, err
				}
				tr.Clear(from.outKey(r.TableID))
				tr.Clear(from.fvKey(r.TableID))
				return true, nil
			}
			cur, err := from.cat.ReadForUpdate(tr, r.Table)
			if err != nil {
				return false, err
			}
			if cur != nil && cur.ID == r.TableID {
				if x, err := extOf(cur); err != nil {
					return false, err
				} else if x != nil && x.ID == r.ID {
					nt := cur.Clone()
					delete(nt.Ext, ExtName)
					if err := from.srv.Backup().UntapTx(tr, nt, r.TableID, r.ID); err != nil {
						return false, err
					}
					return false, from.cat.Save(tr, nt)
				}
			}
			return false, from.srv.Backup().UntapTx(tr, nil, r.TableID, r.ID)
		})
		if err != nil {
			return err
		}
		if _, err := m.dir.Update(ctx, r.Table, func(cur *placement.Entry, _ int64) (*placement.Entry, error) {
			if cur == nil || cur.State != placement.StateMoving || cur.To != r.To || cur.Cell != r.From {
				return cur, nil
			}
			cur.State, cur.To = placement.StateBound, ""
			if unfenced {
				cur.Epoch = ev
			}
			return cur, nil
		}); err != nil {
			return err
		}
		m.router.Invalidate(r.Table)
	}
	if r.TableID != "" && to != nil {
		if err := m.clearInbound(ctx, to, r.Table, r.TableID, r.ID); err != nil {
			return err
		}
	}
	_, err := m.save(ctx, r, func(cur *Record) {
		cur.State, cur.Error, cur.EndedMs, cur.AbortRequested = StateAborted, reason, m.nowMs(), false
		if reason != "" {
			cur.State = StateFailed
		}
		cur.Owner, cur.LeaseMs = "", 0
	})
	return err
}

// clearInbound removes the copy of move id in cell c (aborted): prefix,
// counters, stream records and boundaries, the Inbound record.
func (m *Migrator) clearInbound(ctx context.Context, c *cell, name, tableID, id string) error {
	_, err := fdbx.Run(ctx, c.db, func(tr fdb.Transaction) (struct{}, error) {
		in, err := c.inbound(tr, tableID)
		if err != nil || in == nil || in.ID != id || in.State == inPublished {
			return struct{}{}, err
		}
		if err := c.cat.ClearMovedTx(tr, name, tableID); err != nil {
			return struct{}{}, err
		}
		if err := c.streams.ForgetTx(tr, tableID); err != nil {
			return struct{}{}, err
		}
		tr.Clear(c.inKey(tableID))
		return struct{}{}, nil
	})
	return err
}
