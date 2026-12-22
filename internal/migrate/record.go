package migrate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/directory"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// States of a move (Record.State), in order. ABORTED and FAILED end a move
// rolled back; DONE one that switched.
const (
	// StateRequested: asked (Request, dynafdbctl tables migrate); a
	// supervisor checks and starts it.
	StateRequested = "REQUESTED"
	// StateCopying: journal on in the source, items copied into the
	// target (job KindCopy).
	StateCopying = "COPYING"
	// StateCatchup: the journal is replayed into the target by rounds
	// (job KindCatchup) until the lag is small.
	StateCatchup = "CATCHUP"
	// StateFencing: directory MOVING, source fenced, journal drained,
	// target published. Requests on the table wait meanwhile.
	StateFencing = "FENCING"
	// StatePublished: the target serves the table (no way back); the
	// directory and the source are finished.
	StatePublished = "PUBLISHED"
	StateDone      = "DONE"
	StateAborted   = "ABORTED"
	StateFailed    = "FAILED"
)

// Terminal reports whether a move in state s is over.
func Terminal(s string) bool { return s == StateDone || s == StateAborted || s == StateFailed }

// Round is one catch-up round: the journal records replayed and how long
// the round took.
type Round struct {
	Records int64 `json:"records"`
	Ms      int64 `json:"ms"`
}

// Record is a move, kept in the global directory's "migrate" directory
// (one per table name, the last move of the name). It is the control
// channel (requests, aborts, status) and the supervisors' plan; the
// cells keep their own guards (see doc.go).
type Record struct {
	ID      string `json:"id"`
	Table   string `json:"table"`
	TableID string `json:"tableId,omitempty"`
	From    string `json:"from,omitempty"`
	To      string `json:"to"`
	State   string `json:"state"`
	Error   string `json:"error,omitempty"`
	// AbortRequested asks the supervisor to roll the move back (refused
	// once PUBLISHED).
	AbortRequested bool `json:"abortRequested,omitempty"`
	// Epoch is the directory epoch of the table in From; NewEpoch the one
	// it gets in To (or back in From after an abort past the fence).
	Epoch    int64 `json:"epoch,omitempty"`
	NewEpoch int64 `json:"newEpoch,omitempty"`
	// Schema fingerprints what the copy depends on (keys, indexes, TTL):
	// the fence refuses a table whose schema changed meanwhile.
	Schema string `json:"schema,omitempty"`

	CopyJob   string            `json:"copyJob,omitempty"`
	Round     int               `json:"round,omitempty"`
	RoundJob  string            `json:"roundJob,omitempty"`
	RoundFrom keys.Versionstamp `json:"roundFrom"`
	RoundTo   keys.Versionstamp `json:"roundTo"`
	Rounds    []Round           `json:"rounds,omitempty"`

	// Progress and measures.
	Items       int64 `json:"items,omitempty"`
	Bytes       int64 `json:"bytes,omitempty"`
	Drained     int64 `json:"drained,omitempty"`
	Tokens      int64 `json:"tokens,omitempty"`
	StreamBytes int64 `json:"streamBytes,omitempty"`
	// FenceMs is the unavailability window: from the fence commit to the
	// publish commit in the target (the router reaches the target as soon
	// as it is published, the directory still MOVING); SwitchMs from the
	// publish to the directory naming the target.
	FenceMs  int64 `json:"fenceMs,omitempty"`
	SwitchMs int64 `json:"switchMs,omitempty"`

	RequestedMs int64 `json:"requestedMs"`
	StartedMs   int64 `json:"startedMs,omitempty"`
	CopiedMs    int64 `json:"copiedMs,omitempty"`
	FencedMs    int64 `json:"fencedMs,omitempty"`
	PublishedMs int64 `json:"publishedMs,omitempty"`
	EndedMs     int64 `json:"endedMs,omitempty"`
	// NotBeforeMs delays the next attempt of a REQUESTED move (the
	// target still holds a fresh remnant of the table).
	NotBeforeMs int64 `json:"notBeforeMs,omitempty"`

	// Owner and LeaseMs: the supervisor driving the move, until when.
	Owner   string `json:"owner,omitempty"`
	LeaseMs int64  `json:"leaseMs,omitempty"`
}

// Control reads and writes the move records in the global directory
// (dynafdbctl uses it without serving any cell).
type Control struct {
	db  *fdbx.DB
	sub directory.DirectorySubspace
	now func() time.Time
}

// OpenControl opens the move records of the global root of db (the
// placement directory's database).
func OpenControl(ctx context.Context, db *fdbx.DB) (*Control, error) {
	sub, err := db.Dir(ctx, "migrate")
	if err != nil {
		return nil, err
	}
	return &Control{db: db, sub: sub, now: time.Now}, nil
}

func (c *Control) key(table string) fdb.Key { return c.sub.Pack(tuple.Tuple{"m", table}) }

func (c *Control) getTx(tr fdb.ReadTransaction, table string) (*Record, error) {
	v, err := tr.Get(c.key(table)).Get()
	if err != nil || v == nil {
		return nil, err
	}
	var r Record
	if err := json.Unmarshal(v, &r); err != nil {
		return nil, fmt.Errorf("migrate: record of %q: %w", table, err)
	}
	return &r, nil
}

func (c *Control) putTx(tr fdb.Transaction, r *Record) error {
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	tr.Set(c.key(r.Table), b)
	return nil
}

// Get returns the record of the last move of table (nil when none).
func (c *Control) Get(ctx context.Context, table string) (*Record, error) {
	return fdbx.Read(ctx, c.db, func(tr fdb.ReadTransaction) (*Record, error) { return c.getTx(tr, table) })
}

// List returns every move record, by table name.
func (c *Control) List(ctx context.Context) ([]*Record, error) {
	return fdbx.Read(ctx, c.db, func(tr fdb.ReadTransaction) ([]*Record, error) {
		b, e := c.sub.Sub("m").FDBRangeKeys()
		kvs, err := fdbx.ReadAll(tr, b.FDBKey(), e.FDBKey())
		if err != nil {
			return nil, err
		}
		out := make([]*Record, 0, len(kvs))
		for _, kv := range kvs {
			var r Record
			if err := json.Unmarshal(kv.Value, &r); err != nil {
				return nil, err
			}
			out = append(out, &r)
		}
		return out, nil
	})
}

// ErrBusy is returned by Request when a move of the table is in progress.
var ErrBusy = errors.New("migrate: a move of this table is in progress")

// Request asks for table to move to cell to: a REQUESTED record that a
// supervisor (dynafdb -cells, worker role) checks and starts. It is
// refused while another move of the table is in progress.
func (c *Control) Request(ctx context.Context, table, to string) (*Record, error) {
	if !catalog.ValidTableName(table) {
		return nil, fmt.Errorf("migrate: invalid table name %q", table)
	}
	if to == "" {
		return nil, errors.New("migrate: no target cell")
	}
	id := protocol.NewUUID()
	now := c.now().UnixMilli()
	return fdbx.Run(ctx, c.db, func(tr fdb.Transaction) (*Record, error) {
		cur, err := c.getTx(tr, table)
		if err != nil {
			return nil, err
		}
		if cur != nil && cur.ID == id {
			return cur, nil // our own commit, replayed
		}
		if cur != nil && !Terminal(cur.State) {
			return cur, ErrBusy
		}
		r := &Record{ID: id, Table: table, To: to, State: StateRequested, RequestedMs: now}
		return r, c.putTx(tr, r)
	})
}

// Abort asks for the move of table to be rolled back. The supervisor
// does it at any step before PUBLISHED; afterwards the move ends DONE and
// the record says the abort was refused.
func (c *Control) Abort(ctx context.Context, table string) (*Record, error) {
	return fdbx.Run(ctx, c.db, func(tr fdb.Transaction) (*Record, error) {
		cur, err := c.getTx(tr, table)
		if err != nil || cur == nil {
			return cur, err
		}
		if Terminal(cur.State) {
			return cur, nil
		}
		cur.AbortRequested = true
		return cur, c.putTx(tr, cur)
	})
}

// Delete removes the record of a finished move.
func (c *Control) Delete(ctx context.Context, table string) error {
	_, err := fdbx.Run(ctx, c.db, func(tr fdb.Transaction) (struct{}, error) {
		cur, err := c.getTx(tr, table)
		if err != nil || cur == nil {
			return struct{}{}, err
		}
		if !Terminal(cur.State) {
			return struct{}{}, ErrBusy
		}
		tr.Clear(c.key(table))
		return struct{}{}, nil
	})
	return err
}

// update changes the record of move id in a transaction: fn gets the
// current record (it is not called when the record is gone or belongs to
// another move: errLost) and modifies it.
func (c *Control) update(ctx context.Context, table, id string, fn func(r *Record) error) (*Record, error) {
	return fdbx.Run(ctx, c.db, func(tr fdb.Transaction) (*Record, error) {
		cur, err := c.getTx(tr, table)
		if err != nil {
			return nil, err
		}
		if cur == nil || cur.ID != id {
			return nil, errLost
		}
		if err := fn(cur); err != nil {
			return nil, err
		}
		return cur, c.putTx(tr, cur)
	})
}

var errLost = errors.New("migrate: move record gone or replaced")
