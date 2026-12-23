package globaltables

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// Dispatcher runs a request in a cell without the HTTP layer
// (server.Server.Dispatch).
type Dispatcher interface {
	Dispatch(ctx context.Context, req *protocol.Request) (any, error)
}

// FrontConfig configures a Front.
type FrontConfig struct {
	Service *Service
	// Regional is the server of the region's own cell; Strong the server
	// of the multi-region cell (nil when the group has none).
	Regional Dispatcher
	Strong   Dispatcher
	// Targets are the operations to serve (the regional server's,
	// protocol.Server.Targets).
	Targets []string
	// Auth and Metrics: the front authenticates and observes every request
	// once (the cells' servers are only dispatched to).
	Auth    protocol.Authenticator
	Metrics protocol.Metrics
	// Edge bounds and audits the requests of the DynamoDB API.
	Edge   protocol.Edge
	Logger *slog.Logger
}

// Front is the HTTP handler of a region with peers: the inter-region API
// (PathPrefix), and the DynamoDB API routed to the region's cell or to the
// multi-region cell. A table goes to the multi-region cell when the front
// knows it as one this region serves (State.VisibleTo: a STRONG replica, or
// the owner); the set is re-read every RefreshEvery, after this region's
// own changes, on a peer's refresh call, and on demand (CreateTable, and a
// ResourceNotFoundException from the other cell, which is then asked
// again: nothing ran where the table is not). See doc.go.
type Front struct {
	cfg   FrontConfig
	svc   *Service
	proto *protocol.Server

	visible  atomic.Pointer[map[string]bool]
	refresh  chan struct{}
	stopOnce sync.Once

	// Reroutes counts requests replayed in the other cell after a
	// ResourceNotFoundException.
	Reroutes atomic.Int64
}

// NewFront builds the front. Call Run to keep its view of the
// multi-region cell fresh.
func NewFront(cfg FrontConfig) *Front {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	f := &Front{cfg: cfg, svc: cfg.Service, refresh: make(chan struct{}, 1)}
	empty := map[string]bool{}
	f.visible.Store(&empty)
	f.proto = protocol.NewServer(protocol.Config{Logger: cfg.Logger, Metrics: cfg.Metrics, Edge: cfg.Edge, Auth: cfg.Auth})
	for _, t := range cfg.Targets {
		f.proto.Register(t, f.route)
	}
	cfg.Service.OnStrongChange(func(name string) {
		select {
		case f.refresh <- struct{}{}:
		default:
		}
	})
	return f
}

// ServeHTTP implements http.Handler.
func (f *Front) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, PathPrefix) {
		f.svc.ServeInternal(w, r)
		return
	}
	f.proto.ServeHTTP(w, r)
}

// Run re-reads the multi-region cell's tables until ctx ends.
func (f *Front) Run(ctx context.Context) {
	if f.cfg.Strong == nil {
		return
	}
	t := time.NewTicker(f.svc.cfg.RefreshEvery)
	defer t.Stop()
	for {
		if err := f.Refresh(ctx); err != nil && ctx.Err() == nil {
			f.cfg.Logger.Warn("globaltables: refresh of the multi-region cell", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		case <-f.refresh:
		}
	}
}

// Refresh re-reads the set of multi-region cell tables this region serves.
func (f *Front) Refresh(ctx context.Context) error {
	sc := f.svc.cell(Strong)
	if sc == nil {
		return nil
	}
	set := map[string]bool{}
	start := ""
	for {
		type page struct {
			names []string
			last  string
			more  bool
		}
		p, err := fdbx.Read(ctx, sc.cat.DB(), func(tr fdb.ReadTransaction) (page, error) {
			names, more, err := sc.cat.ListNames(tr, start, 500)
			if err != nil {
				return page{}, err
			}
			pg := page{more: more && len(names) > 0}
			for _, n := range names {
				t, err := sc.cat.Lookup(tr, n)
				if err != nil {
					return page{}, err
				}
				if t != nil && Get(t).VisibleTo(f.svc.cfg.Region) {
					pg.names = append(pg.names, n)
				}
				pg.last = n
			}
			return pg, nil
		})
		if err != nil {
			return err
		}
		for _, n := range p.names {
			set[n] = true
		}
		if !p.more {
			break
		}
		start = p.last
	}
	f.visible.Store(&set)
	return nil
}

// refreshName re-reads one name of the multi-region cell; it reports
// whether the table is served there.
func (f *Front) refreshName(ctx context.Context, name string) bool {
	sc := f.svc.cell(Strong)
	if sc == nil || name == "" {
		return false
	}
	t, _, _, err := lookup(ctx, sc.cat, name)
	if err != nil {
		return f.isStrong(name)
	}
	vis := t != nil && Get(t).VisibleTo(f.svc.cfg.Region)
	for {
		cur := f.visible.Load()
		if (*cur)[name] == vis {
			return vis
		}
		next := make(map[string]bool, len(*cur)+1)
		for k, v := range *cur {
			next[k] = v
		}
		if vis {
			next[name] = true
		} else {
			delete(next, name)
		}
		if f.visible.CompareAndSwap(cur, &next) {
			return vis
		}
	}
}

func (f *Front) isStrong(name string) bool { return (*f.visible.Load())[name] }

// Strong reports whether the front routes table name to the multi-region
// cell (tests, admin).
func (f *Front) Strong(name string) bool { return f.isStrong(name) }

func isNotFound(err error) bool { return protocol.IsError(err, "ResourceNotFoundException") }

func (f *Front) route(ctx context.Context, req *protocol.Request) (any, error) {
	if f.cfg.Strong == nil {
		return f.cfg.Regional.Dispatch(ctx, req)
	}
	switch req.Operation {
	case "ListTables":
		return f.listTables(ctx, req)
	case "CreateTable":
		var in struct{ TableName *string }
		_ = json.Unmarshal(req.Body, &in)
		if f.refreshName(ctx, str(in.TableName)) {
			return f.cfg.Strong.Dispatch(ctx, req)
		}
		return f.cfg.Regional.Dispatch(ctx, req)
	}
	names := requestTables(req.Body)
	strong := 0
	for _, n := range names {
		if f.isStrong(n) {
			strong++
		}
	}
	switch {
	case len(names) == 0:
		return f.cfg.Regional.Dispatch(ctx, req)
	case strong == 0 || strong == len(names):
		first, other := f.cfg.Regional, f.cfg.Strong
		if strong > 0 {
			first, other = f.cfg.Strong, f.cfg.Regional
		}
		out, err := first.Dispatch(ctx, req)
		if !isNotFound(err) || len(names) != 1 {
			return out, err
		}
		// The table may have moved between the cells (conversion, or a
		// stale view): ask the multi-region cell again, then the other
		// cell if that changed the route.
		if now := f.refreshName(ctx, names[0]); now != (strong > 0) {
			f.Reroutes.Add(1)
			return other.Dispatch(ctx, req)
		}
		return out, err
	case strings.HasPrefix(req.Operation, "Transact") || req.Operation == "ExecuteTransaction":
		// Refused there (a STRONG table takes no transaction).
		return f.cfg.Strong.Dispatch(ctx, req)
	default:
		return nil, validation(MsgMixed)
	}
}

// listTables merges the region's tables with the multi-region cell's
// tables it serves, page by page (the start name is meaningful in both).
func (f *Front) listTables(ctx context.Context, req *protocol.Request) (any, error) {
	out, err := f.cfg.Regional.Dispatch(ctx, req)
	if err != nil {
		return out, err
	}
	b, ok := out.([]byte)
	if !ok {
		if b, err = protocol.EncodeResult(out); err != nil {
			return nil, err
		}
	}
	var page api.ListTablesOutput
	if err := json.Unmarshal(b, &page); err != nil {
		return nil, err
	}
	var in api.ListTablesInput
	_ = json.Unmarshal(req.Body, &in) // valid: the regional cell accepted it
	limit := 100
	if in.Limit != nil {
		limit = int(*in.Limit)
	}
	start := str(in.ExclusiveStartTableName)
	upTo := ""
	if page.LastEvaluatedTableName != nil {
		upTo = *page.LastEvaluatedTableName
	}
	names := append([]string(nil), page.TableNames...)
	for n := range *f.visible.Load() {
		if n > start && (upTo == "" || n <= upTo) {
			names = append(names, n)
		}
	}
	sort.Strings(names)
	res := &api.ListTablesOutput{TableNames: names}
	switch {
	case len(names) > limit:
		res.TableNames = names[:limit]
		res.LastEvaluatedTableName = api.Ptr(names[limit-1])
	case upTo != "":
		res.LastEvaluatedTableName = api.Ptr(upTo)
	}
	if res.TableNames == nil {
		res.TableNames = []string{}
	}
	return res, nil
}

// requestTables lists the tables a request names (sorted, unique): table
// names and ARNs, GlobalTableName, RequestItems, TransactItems, resource,
// stream, backup and export ARNs, shard iterators (they start with their
// stream ARN) and PartiQL statements. Read leniently: the cell reports
// malformed members.
func requestTables(body []byte) []string {
	var top map[string]json.RawMessage
	if json.Unmarshal(body, &top) != nil {
		return nil
	}
	seen := map[string]bool{}
	add := func(n string) {
		if strings.HasPrefix(n, "arn:") {
			n = tableFromARN(n)
		}
		if n != "" {
			seen[n] = true
		}
	}
	sv := func(raw json.RawMessage) string {
		var v string
		_ = json.Unmarshal(raw, &v)
		return v
	}
	for _, k := range []string{"TableName", "GlobalTableName", "ResourceArn", "StreamArn", "TableArn", "BackupArn", "ExportArn", "ShardIterator"} {
		if raw, ok := top[k]; ok {
			add(sv(raw))
		}
	}
	if raw, ok := top["RequestItems"]; ok {
		var m map[string]json.RawMessage
		if json.Unmarshal(raw, &m) == nil {
			for n := range m {
				add(n)
			}
		}
	}
	if raw, ok := top["TransactItems"]; ok {
		var items []map[string]struct{ TableName *string }
		if json.Unmarshal(raw, &items) == nil {
			for _, it := range items {
				for _, m := range it {
					add(str(m.TableName))
				}
			}
		}
	}
	if raw, ok := top["Statement"]; ok {
		add(StatementTable(sv(raw)))
	}
	for _, k := range []string{"TransactStatements", "Statements"} {
		if raw, ok := top[k]; ok {
			var sts []struct{ Statement *string }
			if json.Unmarshal(raw, &sts) == nil {
				for _, st := range sts {
					add(StatementTable(str(st.Statement)))
				}
			}
		}
	}
	out := make([]string, 0, len(seen))
	for n := range seen {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

// tableFromARN returns the table of arn:...:table/<name>[/...] ("" when
// the ARN names no table).
func tableFromARN(arn string) string {
	_, rest, ok := strings.Cut(arn, ":table/")
	if !ok {
		return ""
	}
	name, _, _ := strings.Cut(rest, "/")
	if i := strings.IndexByte(name, '|'); i >= 0 { // shard iterator
		name = name[:i]
	}
	return name
}
