package exec

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/qneyrat/dynafdb/internal/capacity"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/engine"
	"github.com/qneyrat/dynafdb/internal/expr"
	"github.com/qneyrat/dynafdb/internal/partiql"
	"github.com/qneyrat/dynafdb/internal/protocol"
	"github.com/qneyrat/dynafdb/internal/types"
)

func sprintf(format string, a ...any) string { return fmt.Sprintf(format, a...) }

// selected is one page of a SELECT.
type selected struct {
	items    []types.Item
	next     *string
	last     types.Item // LastEvaluatedKey
	consumed capacity.Consumed
}

// readKeys names the key of the target of a SELECT.
func readKeys(t *catalog.Table, ix *catalog.Index) partiql.ReadKeys {
	if ix == nil {
		ks := t.KeySchema
		return partiql.ReadKeys{Partition: ks.PartitionKey, Sort: ks.SortKey, PKind: ks.PartitionKind, SKind: ks.SortKind}
	}
	k := partiql.ReadKeys{Global: ix.Global}
	if h := ix.HashAttrs(); len(h) > 0 {
		k.Partition, k.PKind = h[0].Name, h[0].Kind
	}
	if r := ix.RangeAttrs(); len(r) > 0 {
		k.Sort, k.SKind = r[0].Name, r[0].Kind
	}
	return k
}

// pageToken is the NextToken of a SELECT: the reads (disjuncts, by position
// in read order; 0 for a scan) the page left, in order, each with the key it
// resumes after. Request is the hash of the statement and its parameters.
// Its form is DynamoDB Local's (base64 JSON); clients must treat it as
// opaque.
type pageToken struct {
	CreationTime float64    `json:"creationTime"`
	Request      string     `json:"request"`
	Left         []leftRead `json:"left"`
	Version      string     `json:"version"`
}

type leftRead struct {
	Read  int        `json:"read"`
	Start types.Item `json:"exclusiveNextKey,omitzero"`
}

const tokenVersion = "V2"

// requestID identifies a statement and its parameters in a NextToken.
func requestID(statement string, params []types.AV) string {
	h := sha256.New()
	fmt.Fprintf(h, "%d:%s", len(statement), statement)
	b, _ := json.Marshal(params)
	h.Write(b)
	return base64.RawStdEncoding.EncodeToString(h.Sum(nil)[:18])
}

func encodeToken(request string, left []leftRead) (*string, error) {
	b, err := json.Marshal(pageToken{CreationTime: float64(time.Now().UnixMilli()) / 1000, Request: request, Left: left, Version: tokenVersion})
	if err != nil {
		return nil, err
	}
	s := base64.StdEncoding.EncodeToString(b)
	return &s, nil
}

// decodeToken reads a NextToken of a statement of n reads.
func decodeToken(s, request string, n int) ([]leftRead, error) {
	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return nil, validation(MsgInvalidToken)
	}
	var tok pageToken
	if err := json.Unmarshal(b, &tok); err != nil || tok.Version != tokenVersion || len(tok.Left) == 0 {
		return nil, validation(MsgInvalidToken)
	}
	if tok.Request != request {
		return nil, validation(MsgTokenRequest)
	}
	seen := make(map[int]bool, len(tok.Left))
	for _, l := range tok.Left {
		if l.Read < 0 || l.Read >= n || seen[l.Read] {
			return nil, validation(MsgInvalidToken)
		}
		seen[l.Read] = true
	}
	return tok.Left, nil
}

// visitOrder puts the reads a page left in the order the next page visits
// them: by read number modulo a bucket count, 16 doubled while the list holds
// more than three quarters of it, and in list order within a bucket (a
// java.util.HashMap keyed on the number; ExtendDB suite, measured on Amazon
// DynamoDB, whose first page follows the read order).
func visitOrder(left []leftRead) []leftRead {
	buckets := 16
	for len(left) > buckets/4*3 {
		buckets *= 2
	}
	out := slices.Clone(left)
	slices.SortStableFunc(out, func(a, b leftRead) int { return a.Read%buckets - b.Read%buckets })
	return out
}

// pageVisits is the most key reads one page of a SELECT makes.
const pageVisits = 10

// selectRead is one read of a SELECT: a scan, a partition (or a part of one),
// or, with point, one item by its full primary key.
type selectRead struct {
	engine.RangeRead
	point types.Item
	// refusal fails the read when it is made: the page goes on with the
	// others.
	refusal error
}

// selectPage reads one page of a SELECT. request identifies the statement in
// its NextToken.
func (x *Executor) selectPage(ctx context.Context, c *compiled, consistent bool, limit int, token *string, request string) (*selected, error) {
	t, ix, p := c.t, c.ix, c.plan
	if ix != nil && ix.Global && consistent {
		return nil, validation(msgGSIConsistent)
	}
	k := readKeys(t, ix)
	rp, err := partiql.PlanRead(p.Cond, k, p.OrderBy, p.Folded)
	if err != nil {
		return nil, clientError(err)
	}
	if p.Cond != nil && !filterRefused(rp) {
		if err := engine.CheckReadKeyPaths(t, ix, p.Cond); err != nil {
			return nil, err
		}
	}
	reads, err := x.planReads(c, rp, consistent)
	if err != nil {
		return nil, err
	}
	var list []leftRead
	if token == nil {
		for i := range reads {
			list = append(list, leftRead{Read: i})
		}
	} else {
		if list, err = decodeToken(*token, request, len(reads)); err != nil {
			return nil, err
		}
		list = visitOrder(list)
	}
	return x.readPage(ctx, c, reads, list, limit, consistent, request)
}

// filterRefused reports whether every read of rp is refused for a key
// attribute in its filter.
func filterRefused(rp *partiql.ReadPlan) bool {
	for _, d := range rp.Disjuncts {
		if d.FilterKey == "" {
			return false
		}
	}
	return !rp.Scan
}

// planReads turns a read plan into reads, with the refusals of a select list
// or a filter that an index does not project.
func (x *Executor) planReads(c *compiled, rp *partiql.ReadPlan, consistent bool) ([]selectRead, error) {
	t, ix, p := c.t, c.ix, c.plan
	base := engine.RangeRead{Table: t, Index: ix, Filter: rp.Filter, Reverse: rp.Reverse, Consistent: consistent}
	reads := []selectRead{{RangeRead: base}}
	if !rp.Scan {
		reads = make([]selectRead, len(rp.Disjuncts))
		for i, d := range rp.Disjuncts {
			r := selectRead{RangeRead: base}
			r.Key, r.Filter = d.Key, d.Filter
			r.point = pointOf(t, ix, d.Key)
			r.refusal = readRefusal(&d)
			reads[i] = r
		}
	}
	if ix == nil || ix.Projection.Type == catalog.ProjectAll {
		return reads, nil
	}
	// Reads by key whose filters all name attributes the index does not
	// project are refused, ahead of the select list; beside another read,
	// such a filter tests the index rows (ExtendDB suite).
	if !rp.Scan {
		var refusal error
		for i := range reads {
			err := engine.CheckFilterProjected(t, ix, reads[i].Filter)
			if err == nil {
				refusal = nil
				break
			}
			if refusal == nil {
				refusal = err
			}
		}
		if refusal != nil {
			return nil, refusal
		}
	}
	var missing []string
	seen := map[string]bool{}
	for _, pr := range p.Projection {
		n := pr.Path[0].Name
		if !seen[n] && !ix.Projects(t, n) {
			missing = append(missing, n)
		}
		seen[n] = true
	}
	if len(missing) > 0 {
		if ix.Global {
			return nil, validation(sprintf("One or more parameter values were invalid: Global secondary index %s does not project [%s]", ix.Name, strings.Join(missing, ", ")))
		}
		for i := range reads {
			reads[i].Fetch = true
		}
	}
	return reads, nil
}

// readRefusal is the refusal of a read by key found when it is made: a key
// value past its size limit, the partition key's first, then a key
// attribute in its filter.
func readRefusal(d *partiql.Disjunct) error {
	if err := keySizeError(d.Key); err != nil {
		return err
	}
	if d.FilterKey != "" {
		return clientError(partiql.FilterKeyError(d.FilterKey))
	}
	return nil
}

// keySizeError refuses a key condition with a value past its size limit.
func keySizeError(kc *expr.KeyCondition) error {
	if keySize(kc.PartitionValue) > types.MaxPartitionKeySize {
		return validation(engine.MsgHashKeyTooLarge)
	}
	if kc.Sort != nil {
		for _, v := range kc.Sort.Values {
			if keySize(v) > types.MaxSortKeySize {
				return validation(engine.MsgRangeKeysTooLarge)
			}
		}
	}
	return nil
}

func isKeySizeError(err error) bool {
	pe, ok := protocol.AsError(err)
	return ok && (pe.Message == engine.MsgHashKeyTooLarge || pe.Message == engine.MsgRangeKeysTooLarge)
}

func keySize(v types.AV) int {
	switch v.Kind {
	case types.KindS:
		return len(v.S)
	case types.KindB:
		return len(v.B)
	}
	return 0
}

// pointOf is the primary key a key condition names in full on the table,
// nil otherwise.
func pointOf(t *catalog.Table, ix *catalog.Index, kc *expr.KeyCondition) types.Item {
	if ix != nil {
		return nil
	}
	ks := t.KeySchema
	key := types.Item{ks.PartitionKey: kc.PartitionValue}
	if ks.HasSortKey() {
		if kc.Sort == nil || kc.Sort.Op != expr.KeyEQ {
			return nil
		}
		key[ks.SortKey] = kc.Sort.Values[0]
	}
	return key
}

// readPage makes the reads of list, in order: at most pageVisits of them, up
// to limit items (an item read by its full key counts even when it does not
// exist) and 1 MB. The page leaves the reads it visited and did not end, then
// those it did not visit. A read that is refused takes a visit and is left;
// when a page visits no other, the request gets the refusal of the last of
// them in read order (ExtendDB suite, measured on Amazon DynamoDB).
func (x *Executor) readPage(ctx context.Context, c *compiled, reads []selectRead, list []leftRead, limit int, consistent bool, request string) (*selected, error) {
	out := &selected{items: []types.Item{}, consumed: capacity.Consumed{TableName: c.t.Name}}
	var (
		left    []leftRead
		lastKey types.Item
		refused = -1
		made    bool
	)
	room := engine.PageBytes
	units := limit
	i := 0
visits:
	for i < len(list) && i < pageVisits && room > 0 && (limit == 0 || units > 0) {
		r := &reads[list[i].Read]
		if r.refusal != nil {
			refused = max(refused, list[i].Read)
			left = append(left, list[i])
			i++
			continue
		}
		made = true
		if r.point != nil {
			// The run of items read by key is read at once.
			var keys []types.Item
			j := i
			for ; j < len(list) && j < pageVisits && (limit == 0 || j-i < units); j++ {
				q := &reads[list[j].Read]
				if q.point == nil || q.refusal != nil {
					break
				}
				keys = append(keys, q.point)
			}
			st, consumed, err := x.Engine.PointReads(ctx, c.t, keys, consistent, room)
			if err != nil {
				return nil, err
			}
			sumConsumed(&out.consumed, consumed)
			for n, s := range st {
				room -= s.Size
				lastKey = keys[n]
				if f := reads[list[i+n].Read].Filter; s.Item != nil && (f == nil || expr.Eval(f, s.Item)) {
					out.items = append(out.items, project(s.Item, c.plan.Projection))
				}
			}
			i += len(st)
			units -= len(st)
			if len(st) < len(keys) {
				break visits
			}
			continue
		}
		q := r.RangeRead
		q.Start, q.Limit, q.Bytes = list[i].Start, units, room
		if q.Start != nil && q.Key != nil && !types.Equal(q.Start[q.Key.PartitionKey], q.Key.PartitionValue) {
			return nil, validation(MsgInvalidToken)
		}
		pg, err := x.Engine.ReadRange(ctx, &q)
		if err != nil {
			return nil, err
		}
		sumConsumed(&out.consumed, pg.Consumed)
		for _, it := range pg.Items {
			out.items = append(out.items, project(it, c.plan.Projection))
		}
		room -= pg.Bytes
		units -= pg.Scanned
		if pg.LastRead != nil {
			lastKey = pg.LastRead
		}
		if pg.LastKey != nil {
			left = append(left, leftRead{Read: list[i].Read, Start: pg.LastKey})
			if room <= 0 {
				out.last = pg.LastKey
			}
			i++
			break
		}
		i++
	}
	if !made && refused >= 0 {
		return nil, reads[refused].refusal
	}
	left = append(left, list[i:]...)
	if limit > 0 && len(out.items) == limit {
		out.last = lastKey
	}
	if len(left) > 0 {
		var err error
		if out.next, err = encodeToken(request, left); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// project applies a SELECT list: each path's value under its key.
func project(it types.Item, ps []partiql.Proj) types.Item {
	if ps == nil {
		return it
	}
	out := types.Item{}
	for _, p := range ps {
		if v, ok := resolve(it, p.Path); ok {
			out[p.Key] = v
		}
	}
	return out
}

// projectNested applies a SELECT list as a ProjectionExpression does: the
// paths keep their place in the item (ExecuteTransaction reads).
func projectNested(it types.Item, ps []partiql.Proj) types.Item {
	if ps == nil {
		return it
	}
	paths := make([]expr.Path, len(ps))
	for i, p := range ps {
		paths[i] = p.Path
	}
	out := expr.Project(it, paths)
	if out == nil {
		out = types.Item{}
	}
	return out
}

func resolve(it types.Item, p expr.Path) (types.AV, bool) {
	v, ok := it[p[0].Name]
	if !ok {
		return types.AV{}, false
	}
	for _, e := range p[1:] {
		switch {
		case e.IsIndex:
			if v.Kind != types.KindL || e.Index >= len(v.L) {
				return types.AV{}, false
			}
			v = v.L[e.Index]
		default:
			if v.Kind != types.KindM {
				return types.AV{}, false
			}
			w, ok := v.M[e.Name]
			if !ok {
				return types.AV{}, false
			}
			v = w
		}
	}
	return v, true
}
