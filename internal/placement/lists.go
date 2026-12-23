package placement

import (
	"context"
	"encoding/json"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/export"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/streams"
)

// Listings: the request goes unchanged to every cell (each validates it
// the same way: the first cell's error is sent), and the pages are merged
// in the order one cell uses, so that pagination works across cells. The
// position a listing resumes from (ExclusiveStartTableName,
// ExclusiveStartBackupArn, the NextToken of exports and imports) does not
// depend on the cell: each cell starts after it, whether or not it holds
// it. ListStreams needs one change for that (streams.WithStartElsewhere).

// fanout sends req to every cell at once; ctxs, when set, gives each cell
// its context. A cell whose handler panicked (dispatchShare) makes the
// answer InternalServerError.
func (r *Router) fanout(ctx context.Context, req *protocol.Request, ctxs []context.Context) ([][]byte, error) {
	outs := make([]any, len(r.cells))
	errs := make([]error, len(r.cells))
	var panicked atomic.Bool
	var wg sync.WaitGroup
	for i, c := range r.cells {
		cctx := ctx
		if ctxs != nil {
			cctx = ctxs[i]
		}
		wg.Add(1)
		go func(i int, c *cellRef, ctx context.Context) {
			defer wg.Done()
			outs[i], errs[i] = r.dispatchShare(ctx, c, req, &panicked)
		}(i, c, cctx)
	}
	wg.Wait()
	if panicked.Load() {
		return nil, protocol.NewInternalServerError("")
	}
	bodies := make([][]byte, len(r.cells))
	for i := range r.cells {
		if errs[i] != nil {
			return nil, errs[i]
		}
		bodies[i] = asBytes(outs[i])
	}
	return bodies, nil
}

// pageLimit reads a page size member (default def when absent or out of
// [1, max]: the cells refuse the request then).
func pageLimit(body []byte, member string, def, max int) int {
	var m map[string]json.RawMessage
	if json.Unmarshal(body, &m) != nil {
		return def
	}
	var n int
	if raw, ok := m[member]; ok && json.Unmarshal(raw, &n) == nil && n >= 1 && n <= max {
		return n
	}
	return def
}

// listTables merges the names of every cell (name order, as one cell).
func (r *Router) listTables(ctx context.Context, req *protocol.Request) (any, error) {
	if len(r.cells) == 1 {
		return r.dispatchDefault(ctx, req)
	}
	bodies, err := r.fanout(ctx, req, nil)
	if err != nil {
		return nil, err
	}
	limit := pageLimit(req.Body, "Limit", 100, 100)
	more := false
	seen := map[string]bool{}
	var names []string
	for _, b := range bodies {
		var p struct {
			TableNames             []string
			LastEvaluatedTableName *string
		}
		if err := json.Unmarshal(b, &p); err != nil {
			return nil, err
		}
		more = more || p.LastEvaluatedTableName != nil
		for _, n := range p.TableNames {
			if !seen[n] {
				seen[n] = true
				names = append(names, n)
			}
		}
	}
	sort.Strings(names)
	if len(names) > limit {
		names, more = names[:limit], true
	}
	out := &api.ListTablesOutput{TableNames: names}
	if out.TableNames == nil {
		out.TableNames = []string{}
	}
	if more && len(names) > 0 {
		out.LastEvaluatedTableName = api.Ptr(names[len(names)-1])
	}
	return out, nil
}

// listStreams merges the streams of every cell: one cell orders them by
// table name then label, answers the page newest first, and gives the
// newest as LastEvaluatedStreamArn.
func (r *Router) listStreams(ctx context.Context, req *protocol.Request) (any, error) {
	if len(r.cells) == 1 {
		return r.dispatchDefault(ctx, req)
	}
	var in struct{ ExclusiveStartStreamArn *string }
	_ = json.Unmarshal(req.Body, &in)
	probes := make([]*streams.StartProbe, len(r.cells))
	ctxs := make([]context.Context, len(r.cells))
	for i := range r.cells {
		probes[i] = &streams.StartProbe{}
		ctxs[i] = streams.WithStartElsewhere(ctx, probes[i])
	}
	bodies, err := r.fanout(ctx, req, ctxs)
	if err != nil {
		return nil, err
	}
	empty := &api.ListStreamsOutput{Streams: []api.Stream{}}
	if in.ExclusiveStartStreamArn != nil {
		found := false
		for _, p := range probes {
			found = found || p.Found()
		}
		if !found {
			return empty, nil // the start stream is nowhere: as one cell
		}
	}
	limit := pageLimit(req.Body, "Limit", streams.MaxListLimit, streams.MaxListLimit)
	more := false
	seen := map[string]bool{}
	var all []api.Stream
	for _, b := range bodies {
		var p api.ListStreamsOutput
		if err := json.Unmarshal(b, &p); err != nil {
			return nil, err
		}
		more = more || p.LastEvaluatedStreamArn != nil
		for _, s := range p.Streams {
			if a := str(s.StreamArn); !seen[a] {
				seen[a] = true
				all = append(all, s)
			}
		}
	}
	sort.Slice(all, func(i, j int) bool {
		ti, tj := str(all[i].TableName), str(all[j].TableName)
		if ti != tj {
			return ti < tj
		}
		return str(all[i].StreamLabel) < str(all[j].StreamLabel)
	})
	if len(all) > limit {
		all, more = all[:limit], true
	}
	out := &api.ListStreamsOutput{Streams: make([]api.Stream, 0, len(all))}
	for i := len(all) - 1; i >= 0; i-- {
		out.Streams = append(out.Streams, all[i])
	}
	if more && len(out.Streams) > 0 {
		out.LastEvaluatedStreamArn = out.Streams[0].StreamArn
	}
	return out, nil
}

// summaries reads the raw summaries of a listing and their ARN member.
func summaries(b []byte, list, arnMember, nextMember string) ([]json.RawMessage, []string, bool, error) {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, nil, false, err
	}
	var items []json.RawMessage
	if raw, ok := m[list]; ok {
		if err := json.Unmarshal(raw, &items); err != nil {
			return nil, nil, false, err
		}
	}
	arns := make([]string, len(items))
	for i, it := range items {
		var x map[string]json.RawMessage
		if json.Unmarshal(it, &x) == nil {
			_ = json.Unmarshal(x[arnMember], &arns[i])
		}
	}
	_, more := m[nextMember]
	return items, arns, more, nil
}

// idAfter is the resource ID of an ARN ".../<kind>/<id>" (backup, export,
// import IDs start with their creation time in milliseconds: their order
// is the listing's order).
func idAfter(arn, kind string) string {
	if i := strings.LastIndex(arn, "/"+kind+"/"); i >= 0 {
		return arn[i+len(kind)+2:]
	}
	return arn
}

type summary struct {
	raw json.RawMessage
	arn string
	id  string
}

// mergeSummaries merges the listings of every cell, sorted by resource ID
// (ascending, or newest first when desc), without duplicates.
func mergeSummaries(bodies [][]byte, list, arnMember, nextMember, kind string, desc bool) ([]summary, bool, error) {
	more := false
	seen := map[string]bool{}
	var all []summary
	for _, b := range bodies {
		items, arns, m, err := summaries(b, list, arnMember, nextMember)
		if err != nil {
			return nil, false, err
		}
		more = more || m
		for i, it := range items {
			if seen[arns[i]] {
				continue
			}
			seen[arns[i]] = true
			all = append(all, summary{raw: it, arn: arns[i], id: idAfter(arns[i], kind)})
		}
	}
	sort.SliceStable(all, func(i, j int) bool {
		if desc {
			return all[i].id > all[j].id
		}
		return all[i].id < all[j].id
	})
	return all, more, nil
}

func raws(s []summary) []json.RawMessage {
	out := make([]json.RawMessage, len(s))
	for i, x := range s {
		out[i] = x.raw
	}
	return out
}

// listBackups merges the backups of every cell: one cell lists them by
// creation time then ID, LastEvaluatedBackupArn being the last of a full
// page followed by more.
func (r *Router) listBackups(ctx context.Context, req *protocol.Request) (any, error) {
	if len(r.cells) == 1 {
		return r.dispatchDefault(ctx, req)
	}
	bodies, err := r.fanout(ctx, req, nil)
	if err != nil {
		return nil, err
	}
	all, more, err := mergeSummaries(bodies, "BackupSummaries", "BackupArn", "LastEvaluatedBackupArn", "backup", false)
	if err != nil {
		return nil, err
	}
	limit := pageLimit(req.Body, "Limit", 100, 100)
	if len(all) > limit {
		all, more = all[:limit], true
	}
	out := map[string]any{"BackupSummaries": raws(all)}
	if more && len(all) > 0 {
		out["LastEvaluatedBackupArn"] = all[len(all)-1].arn
	}
	return encodeNoEscape(out)
}

// listExports merges the exports of every cell, newest first.
func (r *Router) listExports(ctx context.Context, req *protocol.Request) (any, error) {
	return r.listNewest(ctx, req, "ExportSummaries", "ExportArn", "export", "MaxResults")
}

// listImports merges the imports of every cell, newest first.
func (r *Router) listImports(ctx context.Context, req *protocol.Request) (any, error) {
	return r.listNewest(ctx, req, "ImportSummaryList", "ImportArn", "import", "PageSize")
}

func (r *Router) listNewest(ctx context.Context, req *protocol.Request, list, arnMember, kind, sizeMember string) (any, error) {
	if len(r.cells) == 1 {
		return r.dispatchDefault(ctx, req)
	}
	bodies, err := r.fanout(ctx, req, nil)
	if err != nil {
		return nil, err
	}
	all, more, err := mergeSummaries(bodies, list, arnMember, "NextToken", kind, true)
	if err != nil {
		return nil, err
	}
	limit := pageLimit(req.Body, sizeMember, 25, 25)
	if len(all) > limit {
		all, more = all[:limit], true
	}
	out := map[string]any{list: raws(all)}
	if more && len(all) > 0 {
		out["NextToken"] = export.PageToken(all[len(all)-1].id)
	}
	return encodeNoEscape(out)
}
