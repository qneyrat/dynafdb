package throttle

import (
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Defaults of Config.
const (
	DefaultHeartbeat      = time.Second
	DefaultPodTTL         = 5 * time.Second
	DefaultInitialSeconds = 1
	// DefaultAccountTableMax is the per-table account quota of an
	// on-demand table, read and write request units per second, the table
	// and its GSIs together (40,000 by default in every Region, AWS
	// "Quotas in Amazon DynamoDB"; catalog.MaxTableThroughput).
	DefaultAccountTableMax = catalog.MaxTableThroughput
	// idleTable is how long a table nobody asks for keeps its buckets.
	idleTable = 10 * time.Minute
)

// Config configures a Limiter. The zero value takes the defaults.
type Config struct {
	// BurstSeconds is the unused capacity a bucket keeps (default 300,
	// capacity.DefaultBurstSeconds, as DynamoDB).
	BurstSeconds float64
	// InitialSeconds is what a new bucket holds (default 1 s of its rate):
	// a pod that starts or joins does not mint a 300 s burst.
	InitialSeconds float64
	// Heartbeat is the period of the pod heartbeat, of the recomputation
	// of the shares and of the refresh of the limits (default 1 s).
	Heartbeat time.Duration
	// PodTTL is how long a pod without heartbeat still counts (default 5
	// s, measured in FDB read versions: no clock skew between pods).
	PodTTL time.Duration
	// PodID identifies this pod in the heartbeat directory (default a
	// random UUID).
	PodID string
	// AccountTableMax is the per-table quota of on-demand tables (default
	// 40000).
	AccountTableMax float64
	// Now is the clock of the buckets (default time.Now).
	Now    func() time.Time
	Logger *slog.Logger
	// Context bounds the heartbeat loop started by the server (default
	// context.Background()); when it ends, the pod removes its heartbeat.
	Context context.Context
}

// Limiter admits requests against the throughput of tables and GSIs (see
// the package documentation). Safe for concurrent use.
type Limiter struct {
	cat *catalog.Catalog
	db  *fdbx.DB
	cfg Config
	log *slog.Logger

	mu     sync.RWMutex
	tables map[string]*tableState
	alloc  map[string]float64 // this pod's share by resource key, from the leader
	allocN int64              // version of the allocation applied
	pods   int                // live pods, this one included (>= 1)

	lastTick time.Time
	wg       sync.WaitGroup
	first    func(error) // set by Start: told the result of the first heartbeat

	// Counters (requests).
	Admitted atomic.Int64
	Refused  atomic.Int64
}

// New returns a limiter for the tables of cat. Run (or the server) starts
// its heartbeat; without it the limiter works alone (one pod, limits
// loaded on first use and on Refresh).
func New(cat *catalog.Catalog, cfg Config) *Limiter {
	if cfg.BurstSeconds <= 0 {
		cfg.BurstSeconds = capacity.DefaultBurstSeconds
	}
	if cfg.InitialSeconds <= 0 {
		cfg.InitialSeconds = DefaultInitialSeconds
	}
	if cfg.Heartbeat <= 0 {
		cfg.Heartbeat = DefaultHeartbeat
	}
	if cfg.PodTTL <= 0 {
		cfg.PodTTL = DefaultPodTTL
	}
	if cfg.PodID == "" {
		cfg.PodID = protocol.NewUUID()
	}
	if cfg.AccountTableMax <= 0 {
		cfg.AccountTableMax = DefaultAccountTableMax
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Context == nil {
		cfg.Context = context.Background()
	}
	return &Limiter{cat: cat, db: cat.DB(), cfg: cfg, log: cfg.Logger, tables: map[string]*tableState{}, pods: 1, lastTick: cfg.Now()}
}

// Config returns the configuration, defaults applied.
func (l *Limiter) Config() Config { return l.cfg }

// Pods returns the number of live API pods seen at the last heartbeat.
func (l *Limiter) Pods() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.pods
}

// tableState holds the buckets of one table.
type tableState struct {
	mu      sync.Mutex
	name    string
	id      string
	arn     string
	missing bool      // absent or not active: everything is admitted
	retryAt time.Time // when a missing table is looked up again
	used    atomic.Int64
	res     map[string]*res // by scope+kind: "t/r", "i/3/w", "a/r"
	gsis    map[string]string
}

// res is one throttled resource: the table, a GSI, or the account quota
// of an on-demand table, for reads or writes.
type res struct {
	key   string // heartbeat key: tableID/scope/kind
	kind  capacity.Kind
	limit string
	index string
	total float64 // configured rate, all pods together
	share float64
	// b is the pod's bucket; nil while blocked: the allocation gives this
	// pod no share of the resource yet (it joined after it was written),
	// and everything is refused until the leader allocates it some.
	b       *capacity.Bucket
	blocked bool

	used    float64 // units consumed since the last heartbeat
	refused int     // requests refused since the last heartbeat
	rate    float64 // smoothed consumption, units per second
	hot     int     // heartbeats left during which the pod counts as constrained
}

type spec struct {
	scope string
	kind  capacity.Kind
	limit string
	index string
	rate  float64
}

func kindSuffix(k capacity.Kind) string {
	if k == capacity.Write {
		return "w"
	}
	return "r"
}

// specs lists the throttled resources of a table descriptor.
func (l *Limiter) specs(t *catalog.Table) []spec {
	var out []spec
	add := func(scope, limit, index string, read, write float64) {
		if read > 0 {
			out = append(out, spec{scope, capacity.Read, limit, index, read})
		}
		if write > 0 {
			out = append(out, spec{scope, capacity.Write, limit, index, write})
		}
	}
	if t.Billing.Mode == catalog.BillingPayPerRequest {
		// OnDemandThroughput: absent, 0 or -1 is no table maximum.
		if od := t.OnDemand; od != nil {
			add("t", limitMaxOnDemand, "", float64(od.MaxRead), float64(od.MaxWrite))
		}
		for _, ix := range t.GSIs {
			if od := ix.OnDemand; od != nil {
				add(gsiScope(ix), limitMaxOnDemand, ix.Name, float64(od.MaxRead), float64(od.MaxWrite))
			}
		}
		add("a", limitAccount, "", l.cfg.AccountTableMax, l.cfg.AccountTableMax)
		return out
	}
	add("t", limitProvisioned, "", float64(t.Billing.Read), float64(t.Billing.Write))
	for _, ix := range t.GSIs {
		add(gsiScope(ix), limitProvisioned, ix.Name, float64(ix.Read), float64(ix.Write))
	}
	return out
}

func gsiScope(ix *catalog.Index) string { return "i/" + strconv.FormatUint(ix.Num, 10) }

// target returns the share of a resource the leader allocated to this
// pod (see allocate), or 1/N when nobody published a demand for it.
func (l *Limiter) target(key string) float64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if v, ok := l.alloc[key]; ok {
		return v
	}
	return 1 / float64(l.pods)
}

// apply installs the limits of desc (nil: missing table) in st at now.
func (l *Limiter) apply(st *tableState, desc *catalog.Table, now time.Time) {
	st.mu.Lock()
	defer st.mu.Unlock()
	if desc == nil || !desc.Active() {
		st.missing, st.res, st.gsis, st.id = true, nil, nil, ""
		st.retryAt = now.Add(l.cfg.Heartbeat)
		return
	}
	if st.id != desc.ID {
		st.res = map[string]*res{}
	}
	st.missing, st.id, st.arn = false, desc.ID, l.cat.TableARN(desc.Name)
	st.gsis = map[string]string{}
	for _, ix := range desc.GSIs {
		st.gsis[ix.Name] = gsiScope(ix)
	}
	seen := map[string]bool{}
	for _, sp := range l.specs(desc) {
		k := sp.scope + "/" + kindSuffix(sp.kind)
		seen[k] = true
		r := st.res[k]
		if r == nil {
			r = &res{key: desc.ID + "/" + k, kind: sp.kind}
			st.res[k] = r
		}
		r.limit, r.index = sp.limit, sp.index
		if r.b == nil || r.total != sp.rate { // new, blocked, or changed by UpdateTable
			r.total = sp.rate
			l.reshare(r, now, false)
		}
	}
	for k := range st.res {
		if !seen[k] {
			delete(st.res, k)
		}
	}
}

// reshare sets the bucket rate of r to its total times this pod's share
// (st locked): the share of the allocation at a heartbeat (tick), and at
// most the current one when the limits change in between. A share of 0
// blocks the resource (a bucket of rate 0 would be unlimited); the bucket
// is created afresh, with InitialSeconds, once a share is allocated.
func (l *Limiter) reshare(r *res, now time.Time, tick bool) {
	share := l.target(r.key)
	if !tick && r.b != nil {
		share = min(share, r.share)
	}
	r.share = share
	if share <= 0 {
		r.blocked, r.b = true, nil
		return
	}
	r.blocked = false
	rate := r.total * share
	if r.b == nil {
		r.b = capacity.NewBucket(rate, l.cfg.BurstSeconds, l.cfg.InitialSeconds, now)
		return
	}
	if r.b.Rate() != rate {
		r.b.SetRate(now, rate, l.cfg.BurstSeconds, l.cfg.InitialSeconds)
	}
}

// state returns the buckets of a table, looking its descriptor up on first
// use; nil when it does not exist (the handler reports it) or the lookup
// failed (fail open).
func (l *Limiter) state(ctx context.Context, name string) *tableState {
	now := l.cfg.Now()
	l.mu.RLock()
	st := l.tables[name]
	l.mu.RUnlock()
	if st != nil {
		st.mu.Lock()
		missing, retry := st.missing, st.retryAt
		st.mu.Unlock()
		if !missing {
			st.used.Store(now.UnixNano())
			return st
		}
		if now.Before(retry) {
			return nil
		}
	}
	desc, err := fdbx.Read(ctx, l.db, func(tr fdb.ReadTransaction) (*catalog.Table, error) { return l.cat.Lookup(tr, name) })
	if err != nil {
		l.log.Warn("throttle: table lookup", "table", name, "err", err)
		return nil
	}
	l.mu.Lock()
	if st = l.tables[name]; st == nil {
		st = &tableState{name: name}
		l.tables[name] = st
	}
	l.mu.Unlock()
	st.used.Store(now.UnixNano())
	l.apply(st, desc, now)
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.missing {
		return nil
	}
	return st
}

// Refresh reloads the limits of a table now (the server calls it after a
// CreateTable, UpdateTable or DeleteTable served by this pod; other pods
// see the change at their next heartbeat).
func (l *Limiter) Refresh(ctx context.Context, name string) {
	l.mu.RLock()
	st := l.tables[name]
	l.mu.RUnlock()
	if st == nil {
		return // loaded on first use
	}
	desc, err := fdbx.Read(ctx, l.db, func(tr fdb.ReadTransaction) (*catalog.Table, error) { return l.cat.Lookup(tr, name) })
	if err != nil {
		l.log.Warn("throttle: table refresh", "table", name, "err", err)
		return
	}
	l.apply(st, desc, l.cfg.Now())
}

// Operations that consume capacity.
var (
	readOps  = map[string]bool{"GetItem": true, "Query": true, "Scan": true}
	writeOps = map[string]bool{"PutItem": true, "UpdateItem": true, "DeleteItem": true}
)

// minUnits is what a request is assumed to cost until it ran: reserved at
// admission, released when the real cost is debited.
func minUnits(k capacity.Kind) float64 {
	if k == capacity.Write {
		return 1
	}
	return 0.5
}

// checked lists the resources a request of kind on index uses, the first
// one being the one its units are reserved on.
func (st *tableState) checked(kind capacity.Kind, index string) []*res {
	var out []*res
	add := func(scope string) {
		if r := st.res[scope+"/"+kindSuffix(kind)]; r != nil {
			out = append(out, r)
		}
	}
	if kind == capacity.Read {
		if sc, ok := st.gsis[index]; ok && index != "" {
			add(sc)
		} else {
			add("t")
		}
	} else {
		add("t")
		names := make([]string, 0, len(st.gsis))
		for n := range st.gsis {
			names = append(names, n)
		}
		sort.Strings(names)
		for _, n := range names {
			add(st.gsis[n])
		}
	}
	add("a")
	return out
}

func (st *tableState) refusal(r *res) refusal {
	return refusal{limit: r.limit, kind: r.kind, index: r.index, tableARN: st.arn}
}

// check returns the first resource that refuses (st locked); it is
// counted as constrained at the next heartbeat.
func (st *tableState) check(rs []*res, now time.Time) *res {
	for _, r := range rs {
		if r.blocked || !r.b.Allow(now) {
			r.refused++
			return r
		}
	}
	return nil
}

// Ticket is the admission of one request: the units reserved, released
// when Settle debits what the request really consumed. It is the
// capacity.Gate of batch requests.
type Ticket struct {
	l    *Limiter
	ctx  context.Context
	mu   sync.Mutex
	resv []reservation
}

type reservation struct {
	st    *tableState
	r     *res
	units float64
}

func (t *Ticket) reserve(st *tableState, r *res, units float64, now time.Time) {
	r.b.Take(now, units)
	t.mu.Lock()
	t.resv = append(t.resv, reservation{st, r, units})
	t.mu.Unlock()
}

// Admit decides whether a request may run, before its handler: nil, nil
// when it is not throttled at all (control plane, Streams, missing
// table). A refused request gets the DynamoDB error. Batch operations are
// never refused here: the engine asks the ticket (capacity.Gate) table by
// table after validation.
func (l *Limiter) Admit(ctx context.Context, op string, tables []string, index string, body []byte) (*Ticket, error) {
	switch {
	case readOps[op] || writeOps[op]:
		if len(tables) != 1 {
			return nil, nil
		}
		kind := capacity.Read
		if writeOps[op] {
			kind = capacity.Write
		}
		return l.admitOne(ctx, kind, tables[0], index)
	case op == "BatchGetItem" || op == "BatchWriteItem" || op == "BatchExecuteStatement":
		return &Ticket{l: l, ctx: ctx}, nil
	case op == "TransactGetItems" || op == "TransactWriteItems":
		kind := capacity.Read
		if op == "TransactWriteItems" {
			kind = capacity.Write
		}
		var in struct {
			TransactItems []map[string]struct{ TableName string }
		}
		_ = json.Unmarshal(body, &in)
		items := make([]string, len(in.TransactItems))
		for i, it := range in.TransactItems {
			for _, m := range it {
				items[i] = tableName(m.TableName)
			}
		}
		return l.admitTransaction(ctx, kind, tables, items)
	}
	return nil, nil
}

// AdmitStatement is Admit for ExecuteStatement: a read (SELECT, on index
// when it reads a GSI) or a write of table, refused as GetItem, Query or
// PutItem would be.
func (l *Limiter) AdmitStatement(ctx context.Context, write bool, table, index string) (*Ticket, error) {
	kind := capacity.Read
	if write {
		kind = capacity.Write
	}
	return l.admitOne(ctx, kind, table, index)
}

// AdmitStatements is Admit for ExecuteTransaction: items holds the table of
// each statement in order ("" for one that names none); a refusal is
// TransactionCanceledException with one reason per statement, as for
// TransactWriteItems.
func (l *Limiter) AdmitStatements(ctx context.Context, write bool, items []string) (*Ticket, error) {
	kind := capacity.Read
	if write {
		kind = capacity.Write
	}
	var tables []string
	for _, t := range items {
		if t != "" && !slices.Contains(tables, t) {
			tables = append(tables, t)
		}
	}
	return l.admitTransaction(ctx, kind, tables, items)
}

// admitOne admits a request on one table (and index).
func (l *Limiter) admitOne(ctx context.Context, kind capacity.Kind, table, index string) (*Ticket, error) {
	st := l.state(ctx, table)
	if st == nil {
		return nil, nil
	}
	now := l.cfg.Now()
	st.mu.Lock()
	defer st.mu.Unlock()
	rs := st.checked(kind, index)
	if len(rs) == 0 {
		return nil, nil
	}
	if r := st.check(rs, now); r != nil {
		l.Refused.Add(1)
		return nil, st.refusal(r).err()
	}
	t := &Ticket{l: l, ctx: ctx}
	t.reserve(st, rs[0], minUnits(kind), now)
	l.Admitted.Add(1)
	return t, nil
}

// admitTransaction refuses a transaction when one of its tables is out of
// capacity: TransactionCanceledException, with ProvisionedThroughputExceeded
// (or ThrottlingError for on-demand limits) for the items (items: the table
// of each, in order) of the refused tables and None for the others.
func (l *Limiter) admitTransaction(ctx context.Context, kind capacity.Kind, tables, items []string) (*Ticket, error) {
	now := l.cfg.Now()
	refused := map[string]refusal{}
	type ok struct {
		st *tableState
		r  *res
	}
	var admitted []ok
	for _, name := range tables {
		st := l.state(ctx, name)
		if st == nil {
			continue
		}
		st.mu.Lock()
		rs := st.checked(kind, "")
		if r := st.check(rs, now); r != nil {
			refused[name] = st.refusal(r)
		} else if len(rs) > 0 {
			admitted = append(admitted, ok{st, rs[0]})
		}
		st.mu.Unlock()
	}
	if len(refused) > 0 {
		l.Refused.Add(1)
		reasons := make([]protocol.CancellationReason, 0, len(items))
		for _, name := range items {
			code := protocol.CancellationReason{Code: "None"}
			if r, ok := refused[name]; ok {
				code = r.cancelReason()
			}
			reasons = append(reasons, code)
		}
		return nil, protocol.NewTransactionCanceledException(reasons)
	}
	if len(admitted) == 0 {
		return nil, nil
	}
	t := &Ticket{l: l, ctx: ctx}
	for _, a := range admitted {
		a.st.mu.Lock()
		t.reserve(a.st, a.r, minUnits(kind), now)
		a.st.mu.Unlock()
	}
	l.Admitted.Add(1)
	return t, nil
}

func tableName(s string) string {
	if _, rest, ok := strings.Cut(s, ":table/"); ok && strings.HasPrefix(s, "arn:") {
		name, _, _ := strings.Cut(rest, "/")
		return name
	}
	return s
}

// Admit implements capacity.Gate for BatchGetItem and BatchWriteItem: the
// leading requests of the table whose estimated units fit in what its
// bucket holds (at least one while it is above zero) run, the others are
// returned unprocessed; a table whose bucket (or one of its GSIs', for
// writes) is empty admits nothing and returns its throttling error.
func (t *Ticket) Admit(table string, kind capacity.Kind, units []float64) (int, error) {
	l := t.l
	st := l.state(t.ctx, table)
	if st == nil {
		return len(units), nil
	}
	now := l.cfg.Now()
	st.mu.Lock()
	defer st.mu.Unlock()
	rs := st.checked(kind, "")
	if len(rs) == 0 {
		return len(units), nil
	}
	if r := st.check(rs, now); r != nil {
		l.Refused.Add(1)
		return 0, st.refusal(r).err()
	}
	avail := rs[0].b.Level(now)
	if a := st.res["a/"+kindSuffix(kind)]; a != nil && a != rs[0] {
		avail = min(avail, a.b.Level(now))
	}
	n, sum := 0, 0.0
	for _, u := range units {
		if n > 0 && sum+u > avail {
			break
		}
		sum += u
		n++
	}
	if n < len(units) {
		rs[0].refused++
	}
	t.reserve(st, rs[0], sum, now)
	l.Admitted.Add(1)
	return n, nil
}

// Settle debits what the request really consumed (Call.Capacity) and
// releases the reservations of the ticket (nil: only the usage is
// debited).
func (l *Limiter) Settle(t *Ticket, usage []capacity.Usage) {
	now := l.cfg.Now()
	for _, u := range usage {
		l.mu.RLock()
		st := l.tables[u.Consumed.TableName]
		l.mu.RUnlock()
		if st == nil {
			continue
		}
		st.mu.Lock()
		if !st.missing {
			k := kindSuffix(u.Kind)
			tableUnits := u.Consumed.Table
			for _, v := range u.Consumed.LSI {
				tableUnits += v // local indexes use the table's throughput
			}
			debit(st.res["t/"+k], tableUnits, now)
			for name, v := range u.Consumed.GSI {
				if sc, ok := st.gsis[name]; ok {
					debit(st.res[sc+"/"+k], v, now)
				}
			}
			debit(st.res["a/"+k], u.Consumed.Total(), now)
		}
		st.mu.Unlock()
	}
	if t == nil {
		return
	}
	t.mu.Lock()
	resv := t.resv
	t.resv = nil
	t.mu.Unlock()
	for _, rv := range resv {
		rv.st.mu.Lock()
		if rv.r.b != nil {
			rv.r.b.Give(now, rv.units)
		}
		rv.st.mu.Unlock()
	}
}

func debit(r *res, units float64, now time.Time) {
	if r == nil || units <= 0 {
		return
	}
	if r.b != nil {
		r.b.Take(now, units)
	}
	r.used += units
}

// Rate returns this pod's refill rate for a table (index "" ) or one of
// its GSIs, read or write, in units per second: the configured throughput
// times the pod's share. 0 when the resource is unknown or unlimited.
func (l *Limiter) Rate(table, index string, kind capacity.Kind) float64 {
	l.mu.RLock()
	st := l.tables[table]
	l.mu.RUnlock()
	if st == nil {
		return 0
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	scope := "t"
	if index != "" {
		scope = st.gsis[index]
	}
	if r := st.res[scope+"/"+kindSuffix(kind)]; r != nil && r.b != nil {
		return max(r.b.Rate(), 0)
	}
	return 0
}
