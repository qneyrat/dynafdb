package engine

import (
	"context"
	"errors"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/sigv4"
	"github.com/qneyrat/dynafdb/internal/types"
)

// Engine executes item operations on FoundationDB.
type Engine struct {
	DB      *fdbx.DB
	Catalog *catalog.Catalog
	// Now is the clock (default time.Now).
	Now func() time.Time
	// MarkerGCNow, optional, is the marker GC's clock (default time.Now;
	// markers carry wall-clock times, whatever Now says): tests age markers
	// with it.
	MarkerGCNow func() time.Time

	hooks []MutationHook
}

// New returns an engine over the catalog's database. The built-in stats
// hook (ItemCount and TableSizeBytes of DescribeTable) is registered first.
func New(cat *catalog.Catalog) *Engine {
	e := &Engine{DB: cat.DB(), Catalog: cat, Now: time.Now}
	e.AddHook(StatsHook{Catalog: cat})
	return e
}

// AddHook registers a mutation hook. Hooks run in registration order, in
// every write transaction; register them all before serving (the server
// wiring does it in this order: stats, indexes, TTL, streams).
func (e *Engine) AddHook(h MutationHook) { e.hooks = append(e.hooks, h) }

// Hooks returns the registered hooks.
func (e *Engine) Hooks() []MutationHook { return append([]MutationHook(nil), e.hooks...) }

// Origin describes who writes: the request and its principal, or the
// service itself (TTL deletions).
type Origin struct {
	// Op is the API operation ("PutItem", "TransactWriteItems", ...) or an
	// internal name ("TTL").
	Op string
	// RequestID identifies the request (x-amzn-RequestId); it also names the
	// idempotency marker.
	RequestID string
	Principal sigv4.Principal
	// Service is true for writes made by the service itself; streams record
	// them with userIdentity {Type: Service, PrincipalId:
	// dynamodb.amazonaws.com}.
	Service bool
}

// Tx is the state of one FoundationDB transaction attempt, shared by every
// item written in it (one for PutItem, up to 100 for TransactWriteItems).
// A new Tx is built for each attempt of the retry loop.
type Tx struct {
	Tr     fdb.Transaction
	Origin Origin
	// Now is the request time, fixed for the whole request (all attempts).
	Now time.Time

	nextRecord int // record indexes allocated (MaxRecords at most)
	scratch    map[any]any
}

// MaxRecords is the number of record indexes one transaction can allocate:
// a versionstamp's user version has 2 bytes.
const MaxRecords = 1 << 16

// ErrTooManyRecords fails a write whose transaction allocated more than
// MaxRecords record indexes (Apply returns it, so that it never commits):
// two records would share a versionstamp. No request comes close (100
// items per transaction, a record or two per item and hook).
var ErrTooManyRecords = errors.New("engine: more than 65536 records in one transaction")

// NewTx wraps a transaction attempt.
func NewTx(tr fdb.Transaction, origin Origin, now time.Time) *Tx {
	return &Tx{Tr: tr, Origin: origin, Now: now}
}

// NextRecordIndex allocates the next 2-byte user version of the
// transaction: stream records written in one transaction get 0, 1, 2...
// (decision D8), whatever item or table they belong to. Past MaxRecords
// it does not wrap: it returns 0xFFFF again and Err reports
// ErrTooManyRecords.
func (t *Tx) NextRecordIndex() uint16 {
	n := t.nextRecord
	if n < MaxRecords {
		t.nextRecord++
		return uint16(n)
	}
	t.nextRecord = MaxRecords + 1
	return MaxRecords - 1
}

// Err reports an attempt that cannot commit: ErrTooManyRecords when more
// than MaxRecords record indexes were allocated. Apply checks it after the
// mutation hooks; code that runs hooks or allocates indexes without Apply
// must check it before committing.
func (t *Tx) Err() error {
	if t.nextRecord > MaxRecords {
		return ErrTooManyRecords
	}
	return nil
}

// Scratch returns a per-attempt map hooks may use to share state between
// the mutations of one transaction (keyed by a private type).
func (t *Tx) Scratch() map[any]any {
	if t.scratch == nil {
		t.scratch = map[any]any{}
	}
	return t.scratch
}

// WriteKind is the kind of an item write.
type WriteKind uint8

const (
	WritePut WriteKind = iota + 1
	WriteUpdate
	WriteDelete
	// WriteCheck is a TransactWriteItems ConditionCheck: Check only.
	WriteCheck
)

func (k WriteKind) String() string {
	switch k {
	case WritePut:
		return "Put"
	case WriteUpdate:
		return "Update"
	case WriteDelete:
		return "Delete"
	case WriteCheck:
		return "ConditionCheck"
	}
	return "?"
}

// Mutation is what a hook sees of one item write, inside its transaction.
// Old and New are nil when the item does not exist before or after (a
// delete has New nil; a put on a new key has Old nil). Deleting a missing
// item calls no hook. Old and New may be equal (a put of the same item, an
// update that changes nothing, an idempotent write replayed after
// commit_unknown_result): a hook that must only see changes (streams,
// index units) compares them (types.EqualItems).
type Mutation struct {
	Tx    *Tx
	Table *catalog.Table
	Kind  WriteKind
	// Key is the primary key of the item.
	Key      types.Item
	Old, New types.Item
	// OldSize and NewSize are DynamoDB item sizes (0 when absent).
	OldSize, NewSize int
	// Consumed is the capacity of this write; hooks charge index units to
	// it (AddGSI, AddLSI). Transactions double it afterwards.
	Consumed *capacity.Consumed
}

// MutationHook is the extension point of the write path: secondary
// indexes, streams, TTL and statistics plug in here.
//
// OnMutation runs inside the write transaction, after the condition
// passed and the item chunks were written, once per item write and once
// per transaction attempt (the transaction may retry: a hook must have no
// effect outside m.Tx.Tr and must not keep state across calls, except in
// m.Tx.Scratch()). Returning an error aborts the whole write: a
// *protocol.Error is sent to the client as is (an index key of the wrong
// type is a ValidationException), anything else becomes an internal error.
//
// ValidateItem, when the hook also implements ItemValidator, runs before
// any read, on the item a PutItem is about to write, and after the
// UpdateExpression was applied for UpdateItem; it returns validation
// errors that do not depend on the stored state.
type MutationHook interface {
	Name() string
	OnMutation(ctx context.Context, m *Mutation) error
}

// ItemValidator is implemented by hooks that validate the new item
// (secondary index keys: types.MsgIndexKey* messages).
type ItemValidator interface {
	ValidateItem(t *catalog.Table, kind WriteKind, item types.Item) error
}

// WriteTarget is an item a write is about to change.
type WriteTarget struct {
	Table *catalog.Table
	Key   types.Item
}

// LargeWriteHook is implemented by hooks whose writes can take a
// transaction past FoundationDB's size limit although the request is
// within DynamoDB's (the backup journal records the old item of every
// change while an on-demand backup is taken). PrepareLargeWrite runs
// outside the write's transaction, after it failed with
// transaction_too_large: the hook may write, in transactions of its own,
// what lets it write less in the write's next run, which runs with the
// context it returns. did reports that it wrote something.
type LargeWriteHook interface {
	PrepareLargeWrite(ctx context.Context, targets []WriteTarget) (next context.Context, did bool, err error)
}

// PrepareLargeWrite calls, in order, the hooks that implement
// LargeWriteHook for a write that failed with transaction_too_large. did
// reports that one of them wrote something: running the write again with
// next may then fit.
func (e *Engine) PrepareLargeWrite(ctx context.Context, targets []WriteTarget) (next context.Context, did bool, err error) {
	for _, h := range e.hooks {
		lh, ok := h.(LargeWriteHook)
		if !ok {
			continue
		}
		c, d, err := lh.PrepareLargeWrite(ctx, targets)
		if err != nil {
			return ctx, false, err
		}
		if d {
			ctx, did = c, true
		}
	}
	return ctx, did, nil
}
