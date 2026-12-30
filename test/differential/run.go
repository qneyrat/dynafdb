package differential

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Exec runs one op on one side and returns its normalized result.
func Exec(ctx context.Context, s *Side, op *Op, names *Names) any {
	body := names.Expand(op.Body)
	if op.Kind == KindTTLExpire {
		exp := names.Expired
		if exp == 0 {
			exp = time.Now().Unix() - 100
		}
		body = []byte(strings.ReplaceAll(string(body), "@@EXPIRED@@", strconv.FormatInt(exp, 10)))
	}
	switch op.Kind {
	case KindQueryAll, KindScanAll:
		return paginate(ctx, s, op, body)
	case KindBatchGet:
		return batchGetAll(ctx, s, body)
	case KindStream:
		return readStream(ctx, s, names.Table(op.Slot))
	case KindTableWait:
		r := s.Call(ctx, "UpdateTable", json.RawMessage(body))
		out := map[string]any{"UpdateTable": Norm(r)}
		if r.Status == 200 {
			out["After"] = waitActive(ctx, s, names.Table(op.Slot))
		}
		return out
	case KindTTLExpire:
		r := s.Call(ctx, "PutItem", json.RawMessage(body))
		out := map[string]any{"PutItem": Norm(r)}
		if r.Status == 200 {
			out["Deleted"] = waitDeleted(ctx, s, body)
			d := s.Call(ctx, "DescribeTimeToLive", map[string]any{"TableName": names.Table(op.Slot)})
			out["TimeToLive"] = Norm(d)
		}
		return out
	}
	return Norm(s.Do(ctx, PrefixDynamoDB+op.Target, body))
}

func decode(body []byte) map[string]any {
	var m map[string]any
	_ = json.Unmarshal(body, &m)
	return m
}

func paginate(ctx context.Context, s *Side, op *Op, body []byte) any {
	segments := []int{-1}
	if op.Segments > 0 {
		segments = segments[:0]
		for i := 0; i < op.Segments; i++ {
			segments = append(segments, i)
		}
	}
	var items, caps []any
	count, scanned, pages := 0.0, 0.0, 0
	var lastPage any
	for _, seg := range segments {
		req := decode(body)
		if seg >= 0 {
			req["Segment"], req["TotalSegments"] = seg, op.Segments
		}
		for page := 0; ; page++ {
			if page >= 200 {
				return map[string]any{"error": "harness: more than 200 pages"}
			}
			r := s.Call(ctx, op.Target, req)
			n := Norm(r)
			if r.Status != 200 {
				return map[string]any{"page": float64(pages), "failed": n}
			}
			pages++
			m := n.(map[string]any)
			if l, ok := m["Items"].([]any); ok {
				items = append(items, l...)
			}
			c, _ := m["Count"].(float64)
			sc, _ := m["ScannedCount"].(float64)
			count += c
			scanned += sc
			if cc, ok := m["ConsumedCapacity"]; ok {
				caps = append(caps, cc)
			}
			delete(m, "Items")
			delete(m, "Count")
			delete(m, "ScannedCount")
			delete(m, "ConsumedCapacity")
			lek, ok := r.Body["LastEvaluatedKey"]
			delete(m, "LastEvaluatedKey")
			lastPage = m
			if !ok {
				break
			}
			req["ExclusiveStartKey"] = lek
		}
	}
	if op.Kind == KindScanAll || op.Segments > 0 {
		sortCanon(items)
	} else if len(op.IndexKeys) > 0 {
		sortTies(items, op.IndexKeys)
	}
	if items == nil {
		items = []any{}
	}
	out := map[string]any{"Items": items, "Count": count, "ScannedCount": scanned, "Pages": float64(pages), "Rest": lastPage}
	if caps != nil {
		out["ConsumedCapacity"] = caps
	}
	if op.Segments > 0 {
		// Items fall into segments by hash, which differs between the two
		// sides: page counts differ by nature.
		delete(out, "Pages")
	}
	if op.Kind == KindScanAll && caps != nil {
		// Scan order differs (hash), so items fall on other pages: only
		// the total is comparable.
		out["ConsumedCapacity"] = sumCapacity(caps)
	}
	return out
}

// sumCapacity adds up ConsumedCapacity objects (CapacityUnits, Table and
// per-index CapacityUnits).
func sumCapacity(caps []any) any {
	var sum func(dst map[string]any, src map[string]any)
	sum = func(dst, src map[string]any) {
		for k, v := range src {
			switch x := v.(type) {
			case float64:
				f, _ := dst[k].(float64)
				dst[k] = f + x
			case map[string]any:
				d, ok := dst[k].(map[string]any)
				if !ok {
					d = map[string]any{}
					dst[k] = d
				}
				sum(d, x)
			default:
				dst[k] = v
			}
		}
	}
	out := map[string]any{}
	for _, c := range caps {
		if m, ok := c.(map[string]any); ok {
			sum(out, m)
		}
	}
	return out
}

func batchGetAll(ctx context.Context, s *Side, body []byte) any {
	req := decode(body)
	resp := map[string][]any{}
	var caps []any
	for round := 0; ; round++ {
		if round >= 20 {
			return map[string]any{"error": "harness: UnprocessedKeys after 20 rounds"}
		}
		r := s.Call(ctx, "BatchGetItem", req)
		n := Norm(r)
		if r.Status != 200 {
			return map[string]any{"round": float64(round), "failed": n}
		}
		m := n.(map[string]any)
		if rs, ok := m["Responses"].(map[string]any); ok {
			for t, l := range rs {
				items, _ := l.([]any)
				resp[t] = append(resp[t], items...)
				if resp[t] == nil {
					resp[t] = []any{}
				}
			}
		}
		if cc, ok := m["ConsumedCapacity"].([]any); ok && round == 0 {
			caps = append(caps, cc...)
		}
		uk, _ := r.Body["UnprocessedKeys"].(map[string]any)
		if len(uk) == 0 {
			break
		}
		req["RequestItems"] = uk
	}
	out := map[string]any{}
	rs := map[string]any{}
	for t, l := range resp {
		sortCanon(l)
		rs[t] = l
	}
	out["Responses"] = rs
	if caps != nil {
		sortCanon(caps)
		out["ConsumedCapacity"] = caps
	}
	return out
}

func readStream(ctx context.Context, s *Side, table string) any {
	r := s.Call(ctx, "DescribeTable", map[string]any{"TableName": table})
	if r.Status != 200 {
		return map[string]any{"DescribeTable": Norm(r)}
	}
	tb, _ := r.Body["Table"].(map[string]any)
	arn, _ := tb["LatestStreamArn"].(string)
	if arn == "" {
		return map[string]any{"stream": "none"}
	}
	var shards []map[string]any
	var desc any
	start := ""
	for {
		req := map[string]any{"StreamArn": arn}
		if start != "" {
			req["ExclusiveStartShardId"] = start
		}
		d := s.CallStreams(ctx, "DescribeStream", req)
		if d.Status != 200 {
			return map[string]any{"DescribeStream": Norm(d)}
		}
		sd, _ := d.Body["StreamDescription"].(map[string]any)
		desc = map[string]any{"StreamStatus": sd["StreamStatus"], "StreamViewType": sd["StreamViewType"],
			"KeySchema": clean(sd["KeySchema"]), "TableName": sd["TableName"]}
		l, _ := sd["Shards"].([]any)
		for _, x := range l {
			sh, _ := x.(map[string]any)
			shards = append(shards, sh)
		}
		start, _ = sd["LastEvaluatedShardId"].(string)
		if start == "" {
			break
		}
	}
	var records []any
	for _, sh := range shards {
		id, _ := sh["ShardId"].(string)
		it := s.CallStreams(ctx, "GetShardIterator", map[string]any{"StreamArn": arn, "ShardId": id, "ShardIteratorType": "TRIM_HORIZON"})
		if it.Status != 200 {
			return map[string]any{"GetShardIterator": Norm(it)}
		}
		iter, _ := it.Body["ShardIterator"].(string)
		for i := 0; iter != "" && i < 1000; i++ {
			gr := s.CallStreams(ctx, "GetRecords", map[string]any{"ShardIterator": iter})
			if gr.Status != 200 {
				return map[string]any{"GetRecords": Norm(gr)}
			}
			l, _ := clean(gr.Body["Records"]).([]any)
			records = append(records, l...)
			next, _ := gr.Body["NextShardIterator"].(string)
			if len(l) == 0 {
				break
			}
			iter = next
		}
	}
	return map[string]any{"Stream": desc, "Count": float64(len(records)), "ByKey": byKey(records)}
}

// byKey groups stream records by item key, in stream order within a key:
// DynamoDB orders the records of one item only (and dynafdb's shards, like
// DynamoDB's, spread the items of one transaction).
func byKey(records []any) []any {
	groups := map[string][]any{}
	keys := map[string]any{}
	for _, r := range records {
		m, _ := r.(map[string]any)
		d, _ := m["dynamodb"].(map[string]any)
		k := canon(d["Keys"])
		groups[k] = append(groups[k], r)
		keys[k] = d["Keys"]
	}
	out := make([]any, 0, len(groups))
	for k, l := range groups {
		out = append(out, map[string]any{"Keys": keys[k], "Records": l})
	}
	sort.Slice(out, func(i, j int) bool {
		return canon(out[i].(map[string]any)["Keys"]) < canon(out[j].(map[string]any)["Keys"])
	})
	return out
}

func waitActive(ctx context.Context, s *Side, table string) any {
	deadline := time.Now().Add(60 * time.Second)
	for {
		r := s.Call(ctx, "DescribeTable", map[string]any{"TableName": table})
		if r.Status != 200 {
			return Norm(r)
		}
		tb, _ := r.Body["Table"].(map[string]any)
		busy := tb["TableStatus"] != "ACTIVE"
		gl, _ := tb["GlobalSecondaryIndexes"].([]any)
		for _, x := range gl {
			ix, _ := x.(map[string]any)
			if ix["IndexStatus"] != "ACTIVE" {
				busy = true
			}
		}
		if !busy || time.Now().After(deadline) {
			return Norm(r)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func waitDeleted(ctx context.Context, s *Side, putBody []byte) any {
	req := decode(putBody)
	item, _ := req["Item"].(map[string]any)
	key := map[string]any{"pk": item["pk"]}
	if v, ok := item["sk"]; ok {
		key["sk"] = v
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		r := s.Call(ctx, "GetItem", map[string]any{"TableName": req["TableName"], "Key": key, "ConsistentRead": true})
		if r.Status != 200 {
			return Norm(r)
		}
		if _, ok := r.Body["Item"]; !ok {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// Result of one op on both sides.
type Result struct {
	Index  int
	Op     *Op
	Oracle any
	Ours   any
	Diffs  []Diff
	// Abort is set when DynamoDB Local failed on its own: the episode
	// stops after this op.
	Abort string
	// Before and After are the items a write touches, read on our side
	// around the op (only for ops with RangeGSIs), for known.go.
	Before, After []any
	// Indexed holds the tables, by name, that have an index on our side
	// (only for TransactWriteItems), for known.go.
	Indexed map[string]bool
}

// indexedTables tells which tables of a TransactWriteItems have an index.
func indexedTables(ctx context.Context, s *Side, op *Op, names *Names) map[string]bool {
	out := map[string]bool{}
	items, _ := decode(names.Expand(op.Body))["TransactItems"].([]any)
	for _, it := range items {
		actions, _ := it.(map[string]any)
		for _, a := range actions {
			m, _ := a.(map[string]any)
			name, _ := m["TableName"].(string)
			if _, seen := out[name]; seen || name == "" {
				continue
			}
			t, _ := s.Call(ctx, "DescribeTable", map[string]any{"TableName": name}).Body["Table"].(map[string]any)
			out[name] = t["GlobalSecondaryIndexes"] != nil || t["LocalSecondaryIndexes"] != nil
		}
	}
	return out
}

// currentItems reads the items a write targets (PutItem, UpdateItem,
// DeleteItem, BatchWriteItem, TransactWriteItems), in request order (the
// order of TransactItems), nil for a missing item.
func currentItems(ctx context.Context, s *Side, op *Op, names *Names) []any {
	type target struct {
		table any
		key   map[string]any
	}
	keyOf := func(m map[string]any) map[string]any {
		if it, ok := m["Item"].(map[string]any); ok {
			k := map[string]any{}
			for _, a := range []string{"pk", "sk"} {
				if v, ok := it[a]; ok {
					k[a] = v
				}
			}
			return k
		}
		k, _ := m["Key"].(map[string]any)
		return k
	}
	req := decode(names.Expand(op.Body))
	var ts []target
	switch op.Target {
	case "BatchWriteItem":
		ri, _ := req["RequestItems"].(map[string]any)
		for name, l := range ri {
			ws, _ := l.([]any)
			for _, w := range ws {
				for _, r := range w.(map[string]any) {
					m, _ := r.(map[string]any)
					ts = append(ts, target{name, keyOf(m)})
				}
			}
		}
	case "TransactWriteItems":
		items, _ := req["TransactItems"].([]any)
		for _, it := range items {
			for _, a := range it.(map[string]any) {
				m, _ := a.(map[string]any)
				ts = append(ts, target{m["TableName"], keyOf(m)})
			}
		}
	default:
		ts = append(ts, target{req["TableName"], keyOf(req)})
	}
	out := make([]any, len(ts)) // nil for a missing item (or a request error)
	for i, t := range ts {
		r := s.Call(ctx, "GetItem", map[string]any{"TableName": t.table, "Key": t.key, "ConsistentRead": true})
		if r.Status == 200 {
			out[i] = r.Body["Item"]
		}
	}
	return out
}

// Episode runs ops on both sides in order and calls onResult after each op.
// It deletes the tables of the run at the end.
func Episode(ctx context.Context, oracle, ours *Side, ops []*Op, names *Names, onResult func(Result)) {
	defer Cleanup(context.WithoutCancel(ctx), oracle, ours, names)
	for i, op := range ops {
		if ctx.Err() != nil {
			return
		}
		names.Expired = time.Now().Unix() - 100 // same TTL date on both sides
		a := Exec(ctx, oracle, op, names)
		var before, after []any
		states := op.Kind == KindCall && (len(op.RangeGSIs) > 0 || op.Target == "TransactWriteItems")
		if states {
			before = currentItems(ctx, ours, op, names)
		}
		b := Exec(ctx, ours, op, names)
		if states {
			after = currentItems(ctx, ours, op, names)
		}
		r := Result{Index: i, Op: op, Oracle: a, Ours: b, Diffs: Compare(a, b), Before: before, After: after}
		if op.Target == "TransactWriteItems" && len(r.Diffs) > 0 {
			r.Indexed = indexedTables(ctx, ours, op, names)
		}
		r.Abort = oracleFailure(r)
		onResult(r)
		if r.Abort != "" {
			return
		}
	}
}

// expires reports whether the item a ttlExpire op puts has the attribute
// that an answer of DescribeTimeToLive names.
func expires(op *Op, ttl any) bool {
	m, _ := ttl.(map[string]any)
	d, _ := m["TimeToLiveDescription"].(map[string]any)
	name, _ := d["AttributeName"].(string)
	item, _ := body(op)["Item"].(map[string]any)
	return item[name] != nil
}

func errMessage(v any) string {
	m, _ := v.(map[string]any)
	if f, ok := m["failed"]; ok {
		m, _ = f.(map[string]any)
	}
	s, _ := m["message"].(string)
	return s
}

// oracleFailure tells when DynamoDB Local failed on its own: it lost a
// table both sides created (Local is shared with other agents) or answered
// 500. The two sides then hold different states, so the rest of the
// episode is not comparable: it is aborted (and reported as such).
func oracleFailure(r Result) string {
	switch ea, eb := errType(r.Oracle), errType(r.Ours); {
	case ea == "InternalFailure" && eb != "InternalFailure":
		return "DynamoDB Local answered 500 InternalFailure"
	case ea == "ResourceNotFoundException" && eb != "ResourceNotFoundException" && !strings.Contains(string(r.Op.Body), "-missing"):
		return "DynamoDB Local lost a table that both sides created"
	case ea == "ValidationException" && eb == "" && strings.HasPrefix(errMessage(r.Oracle), "The table does not have the specified index"):
		return "DynamoDB Local lost an index that both sides created"
	}
	// Our online index changes end within the tableWait op; DynamoDB
	// Local's sometimes stay CREATING or DELETING for minutes, or come back.
	a, b := canon(r.Oracle), canon(r.Ours)
	if r.Op.Kind == KindTableWait { // the UpdateTable answer shows CREATING on both
		ma, _ := r.Oracle.(map[string]any)
		mb, _ := r.Ours.(map[string]any)
		a, b = canon(ma["After"]), canon(mb["After"])
	}
	for _, st := range []string{`"IndexStatus":"CREATING"`, `"IndexStatus":"DELETING"`} {
		if strings.Contains(a, st) && !strings.Contains(b, st) {
			return "DynamoDB Local left an index CREATING or DELETING after the change was waited for"
		}
	}
	if m, _ := r.Oracle.(map[string]any); r.Op.Target == "BatchWriteItem" && errType(r.Oracle) == "" {
		uo, _ := m["UnprocessedItems"].(map[string]any)
		mo, _ := r.Ours.(map[string]any)
		uu, _ := mo["UnprocessedItems"].(map[string]any)
		if len(uo) > 0 && len(uu) == 0 {
			return "DynamoDB Local left BatchWriteItem requests unprocessed (no contention in the differential)"
		}
	}
	if r.Op.Kind == KindTTLExpire {
		ma, _ := r.Oracle.(map[string]any)
		mb, _ := r.Ours.(map[string]any)
		if ma["Deleted"] == false && mb["Deleted"] == true {
			// TTL deletes within 48 hours on the real service; DynamoDB
			// Local, busy, sometimes takes more than our 30 s.
			return "DynamoDB Local did not delete an expired item within 30 s"
		}
		if ma["Deleted"] == true && mb["Deleted"] == false && !expires(r.Op, mb["TimeToLive"]) {
			// Its sweep may keep the attribute of an earlier setting.
			return "DynamoDB Local deleted an item that has no TTL date (another attribute is enabled)"
		}
	}
	if r.Op.Kind == KindTableWait {
		m, _ := r.Oracle.(map[string]any)
		u, _ := m["UpdateTable"].(map[string]any)
		mb, _ := r.Ours.(map[string]any)
		if errType(mb["UpdateTable"]) == "" {
			switch u["message"] {
			case "Attempt to change a resource which is still in use: Index is being created.":
				return "DynamoDB Local still creating an index it already described ACTIVE"
			case "Subscriber limit exceeded: Only 5 tables with online indexes can be created simultaneously":
				// Account-wide on Local, which other agents share and
				// where some creations never end; not enforced by us.
				return "DynamoDB Local's limit of 5 tables creating online indexes at once"
			}
		}
	}
	return ""
}

// Cleanup deletes the tables of a run on both sides.
func Cleanup(ctx context.Context, oracle, ours *Side, names *Names) {
	for slot := 0; slot < Slots; slot++ {
		for _, s := range []*Side{oracle, ours} {
			s.Call(ctx, "DeleteTable", map[string]any{"TableName": names.Table(slot)})
		}
	}
}

// Expand returns an op's body with the run's names, for reports.
func (n *Names) ExpandOp(op *Op) string {
	return fmt.Sprintf("%s %s", op.Target, n.Expand(op.Body))
}
