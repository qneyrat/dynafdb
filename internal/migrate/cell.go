package migrate

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/directory"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/placement"
	"github.com/qneyrat/dynafdb/internal/server"
	"github.com/qneyrat/dynafdb/internal/streams"
	"github.com/qneyrat/dynafdb/internal/txn"
)

// ExtName is the descriptor extension (catalog.Table.Ext) of a table
// whose move to another cell is in progress, in its source cell. The fence
// requires it (with the move's ID): an abort removes it, so a delayed
// fence of an aborted move does nothing.
const ExtName = "migrate"

// Ext is Table.Ext[ExtName].
type Ext struct {
	ID string `json:"id"`
	To string `json:"to"`
}

// Inbound states, in the target cell.
const (
	inCopying    = "COPYING"   // copy and catch-up jobs may write
	inDraining   = "DRAINING"  // only the holder of Token writes
	inPublished  = "PUBLISHED" // the table is the cell's
	inAborted    = "ABORTED"   // nothing writes; cleanup pending
	outFenced    = "FENCED"    // source fenced, data kept for the move
	outMovedAway = "MOVED"     // the table is served elsewhere; cleanup after the grace
)

// Inbound is a table being moved into a cell (key ('in', tableID) of the
// cell's "migrate" directory): every write of the move into the cell
// checks it in its own transaction.
type Inbound struct {
	ID    string `json:"id"`
	Name  string `json:"name"`
	From  string `json:"from"`
	State string `json:"state"`
	// Token is the drainer's: writes while DRAINING carry it, a new
	// drainer replaces it (TokenMs: its lease).
	Token   string `json:"token,omitempty"`
	TokenMs int64  `json:"tokenMs,omitempty"`
	// Prefix and Records are the table's prefix and stream records
	// prefix in this cell; SrcPrefix and SrcRecords the source's.
	Prefix     []byte `json:"prefix"`
	Records    []byte `json:"records,omitempty"`
	SrcPrefix  []byte `json:"srcPrefix"`
	SrcRecords []byte `json:"srcRecords,omitempty"`
	// Desc is the hidden descriptor the copy writes through (no stream,
	// no journal), at Prefix.
	Desc *catalog.Table `json:"desc"`
	// CopyJob is the copy job; Round and RoundJob the current catch-up
	// round (a step of another round does nothing).
	CopyJob  string `json:"copyJob,omitempty"`
	Round    int    `json:"round,omitempty"`
	RoundJob string `json:"roundJob,omitempty"`
}

// Outbound is a table moving (or moved) out of a cell (key ('out',
// tableID)): written by the fence with the descriptor taken out of the
// catalog; the fence versionstamp is at ('fv', tableID).
type Outbound struct {
	ID    string         `json:"id"`
	Name  string         `json:"name"`
	To    string         `json:"to"`
	State string         `json:"state"`
	Desc  *catalog.Table `json:"desc"`
	// PITR and Days: point-in-time recovery was enabled at the fence
	// (with that period): the target enables it again.
	PITR bool  `json:"pitr,omitempty"`
	Days int32 `json:"days,omitempty"`
	// MovedMs is when the move ended (MOVED): the cleanup waits for the
	// grace period after it.
	MovedMs int64 `json:"movedMs,omitempty"`
}

// cell is one cell of the router as the mover sees it.
type cell struct {
	name    string
	srv     *server.Server
	cat     *catalog.Catalog
	db      *fdbx.DB
	queue   *jobs.Queue
	streams *streams.Service
	txn     *txn.Executor
	binder  *placement.Binder
	sub     directory.DirectorySubspace
}

func openCell(ctx context.Context, c Cell, b *placement.Binder) (*cell, error) {
	srv := c.Server
	st, err := streams.New(ctx, srv.Catalog, srv.Config.Streams)
	if err != nil {
		return nil, err
	}
	x, err := txn.New(ctx, srv.Engine)
	if err != nil {
		return nil, err
	}
	sub, err := srv.Catalog.DB().Dir(ctx, "migrate")
	if err != nil {
		return nil, err
	}
	if srv.Backup() == nil {
		return nil, fmt.Errorf("migrate: cell %s has no backup service", c.Name)
	}
	return &cell{name: c.Name, srv: srv, cat: srv.Catalog, db: srv.Catalog.DB(), queue: c.Queue,
		streams: st, txn: x, binder: b, sub: sub}, nil
}

func (c *cell) inKey(id string) fdb.Key  { return c.sub.Pack(tuple.Tuple{"in", id}) }
func (c *cell) outKey(id string) fdb.Key { return c.sub.Pack(tuple.Tuple{"out", id}) }
func (c *cell) fvKey(id string) fdb.Key  { return c.sub.Pack(tuple.Tuple{"fv", id}) }

func getJSON[T any](tr fdb.ReadTransaction, k fdb.Key) (*T, error) {
	v, err := tr.Get(k).Get()
	if err != nil || v == nil {
		return nil, err
	}
	var x T
	if err := json.Unmarshal(v, &x); err != nil {
		return nil, fmt.Errorf("migrate: %x: %w", []byte(k), err)
	}
	return &x, nil
}

func putJSON(tr fdb.Transaction, k fdb.Key, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	tr.Set(k, b)
	return nil
}

func (c *cell) inbound(tr fdb.ReadTransaction, tableID string) (*Inbound, error) {
	return getJSON[Inbound](tr, c.inKey(tableID))
}

func (c *cell) outbound(tr fdb.ReadTransaction, tableID string) (*Outbound, error) {
	return getJSON[Outbound](tr, c.outKey(tableID))
}

// fenceVS reads the versionstamp of the fence commit (ok false before).
func (c *cell) fenceVS(tr fdb.ReadTransaction, tableID string) (keys.Versionstamp, bool, error) {
	var vs keys.Versionstamp
	v, err := tr.Get(c.fvKey(tableID)).Get()
	if err != nil || len(v) != keys.VersionstampLen {
		return vs, false, err
	}
	copy(vs[:], v)
	return vs, true, nil
}

// setFenceVS stores the versionstamp of tr's commit at ('fv', tableID).
func (c *cell) setFenceVS(tr fdb.Transaction, tableID string) {
	var v [keys.VersionstampLen + 4]byte
	for i := 0; i < 10; i++ {
		v[i] = 0xFF
	}
	tr.SetVersionstampedValue(c.fvKey(tableID), v[:])
}

// outbounds lists the Outbound records of the cell.
func (c *cell) outbounds(tr fdb.ReadTransaction) (map[string]*Outbound, error) {
	b, e := c.sub.Sub("out").FDBRangeKeys()
	kvs, err := fdbx.ReadAll(tr, b.FDBKey(), e.FDBKey())
	if err != nil {
		return nil, err
	}
	out := map[string]*Outbound{}
	for _, kv := range kvs {
		t, err := c.sub.Unpack(kv.Key)
		if err != nil || len(t) != 2 {
			continue
		}
		id, _ := t[1].(string)
		var o Outbound
		if err := json.Unmarshal(kv.Value, &o); err != nil {
			return nil, err
		}
		out[id] = &o
	}
	return out, nil
}
