package streams_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/streams"
)

// These tests hold what the service does and DynamoDB Local does not
// (decision D13); the rules were measured by the ExtendDB suite, the files are
// named in api.go.

func newClockServer(t *testing.T) (*testEnv, client, *clock) {
	t.Helper()
	clk := &clock{t: time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)}
	e := newServer(t, catalog.Config{Now: clk.Now}, streams.Config{Shards: 1, Now: clk.Now, SplitThreshold: -1})
	e.eng.Now = clk.Now
	return e, client{rawClient{t, e.url}}, clk
}

// keysFrom reads a page from an iterator made with args and returns the keys
// of its records.
func (c client) keysFrom(args map[string]any) string {
	c.t.Helper()
	it := c.ok("streams", "GetShardIterator", args)["ShardIterator"]
	var out []string
	for _, r := range c.ok("streams", "GetRecords", map[string]any{"ShardIterator": it})["Records"].([]any) {
		out = append(out, getPath(r, "dynamodb.Keys.pk.S").(string))
	}
	return strings.Join(out, " ")
}

func TestAtTimestamp(t *testing.T) {
	_, c, clk := newClockServer(t)
	arn := c.createTable("attime", "KEYS_ONLY")
	start := clk.Now()
	for i := range 9 {
		clk.Advance(10 * time.Second)
		c.put("attime", fmt.Sprint(i), nil)
	}
	sh := c.shards(arn, 100)[0]
	at := func(ts any) map[string]any {
		return map[string]any{"StreamArn": arn, "ShardId": sh.ID, "ShardIteratorType": "AT_TIMESTAMP", "Timestamp": ts}
	}
	sec := func(d time.Duration) float64 { return float64(start.Add(d).UnixMilli()) / 1000 }
	for _, tc := range []struct {
		ts   any
		want string
	}{
		{0.001, "0 1 2 3 4 5 6 7 8"},
		{sec(0), "0 1 2 3 4 5 6 7 8"},
		{sec(30 * time.Second), "2 3 4 5 6 7 8"},
		{sec(30*time.Second + time.Millisecond), "3 4 5 6 7 8"},
		{sec(90 * time.Second), "8"},
		{sec(90*time.Second + 500*time.Millisecond), ""},
	} {
		if got := c.keysFrom(at(tc.ts)); got != tc.want {
			t.Errorf("AT_TIMESTAMP %v: %q, want %q", tc.ts, got, tc.want)
		}
	}
	// Past the last record of a closed shard: nothing, as LATEST.
	c.ok("ddb", "UpdateTable", map[string]any{"TableName": "attime", "StreamSpecification": map[string]any{"StreamEnabled": false}})
	clk.Advance(time.Minute)
	if got := c.keysFrom(at(sec(100 * time.Second))); got != "" {
		t.Errorf("AT_TIMESTAMP past a closed shard: %q", got)
	}

	const invalid = "One or more parameter values were invalid: "
	seq := strings.Repeat("0", 28) + "1"
	missing := invalid + "Valid timestamp must be provided when the iterator type is AT_TIMESTAMP"
	future := invalid + "Timestamp parameter cannot be greater than the current timestamp"
	for _, tc := range []struct {
		change map[string]any
		want   string
	}{
		{map[string]any{"Timestamp": nil}, missing},
		{map[string]any{"Timestamp": 0}, missing},
		{map[string]any{"Timestamp": -5}, missing},
		{map[string]any{"Timestamp": float64(clk.Now().Unix() + 5)}, future},
		{map[string]any{"Timestamp": 1e18}, future},
		{map[string]any{"SequenceNumber": seq}, invalid + "SequenceNumber should not be passed for this iterator type"},
		{map[string]any{"ShardIteratorType": "LATEST"}, invalid + "Timestamp should not be passed for this iterator type"},
		{map[string]any{"ShardIteratorType": "AT_SEQUENCE_NUMBER"}, invalid + "SequenceNumber cannot be null"},
		{map[string]any{"ShardIteratorType": "AT_SEQUENCE_NUMBER", "SequenceNumber": seq}, invalid + "Timestamp should not be passed for this iterator type"},
	} {
		args := at(sec(0))
		for k, v := range tc.change {
			args[k] = v
		}
		c.fails("streams", "GetShardIterator", args, "ValidationException", tc.want)
	}
}

// TestClosedShard: where a closed shard ends, and what the sequence numbers
// outside it read.
func TestClosedShard(t *testing.T) {
	e, c, clk := newClockServer(t)
	disable := func(tbl string) {
		c.ok("ddb", "UpdateTable", map[string]any{"TableName": tbl, "StreamSpecification": map[string]any{"StreamEnabled": false}})
	}
	empty := c.createTable("closedempty", "KEYS_ONLY")
	disable("closedempty")
	if sh := c.shards(empty, 100)[0]; sh.End != sh.Start {
		t.Errorf("empty closed shard: %s..%s", sh.Start, sh.End)
	}

	arn := c.createTable("closed", "KEYS_ONLY")
	if sh := c.shards(arn, 100)[0]; sh.End != "" {
		t.Errorf("open shard ends at %s", sh.End)
	}
	c.put("closed", "a", nil)
	c.put("closed", "b", nil)
	disable("closed")
	sh := c.shards(arn, 100)[0]
	recs, _ := c.readShard(arn, sh.ID, 100)
	last := getPath(recs[1], "dynamodb.SequenceNumber").(string)
	if sh.End != last {
		t.Errorf("closed shard ends at %s, last record %s", sh.End, last)
	}
	past := "7" + last[1:]
	if past <= last {
		t.Fatal("bad test number")
	}
	for _, tc := range []struct{ typ, seq, want string }{
		{"AT_SEQUENCE_NUMBER", sh.Start, "a b"},
		{"AT_SEQUENCE_NUMBER", strings.Repeat("0", 21), "a b"},
		{"AFTER_SEQUENCE_NUMBER", strings.Repeat("0", 21), "a b"},
		{"AT_SEQUENCE_NUMBER", last, "b"},
		{"AFTER_SEQUENCE_NUMBER", last, ""},
		{"AT_SEQUENCE_NUMBER", past, "b"},
		{"AFTER_SEQUENCE_NUMBER", past, ""},
	} {
		got := c.keysFrom(map[string]any{"StreamArn": arn, "ShardId": sh.ID, "ShardIteratorType": tc.typ, "SequenceNumber": tc.seq})
		if got != tc.want {
			t.Errorf("%s %s: %q, want %q", tc.typ, tc.seq, got, tc.want)
		}
	}

	// The purge empties the shard before the stream goes: same end.
	clk.Advance(24*time.Hour - time.Second)
	runPurge(t, e)
	if after := c.shards(arn, 100); len(after) != 1 || after[0].End != last {
		t.Errorf("after a purge: %+v, want the end %s", after, last)
	}
}

// TestListStreamsPages: tables in name order, their streams newest first; a
// full page has a LastEvaluatedStreamArn even when it is the last.
func TestListStreamsPages(t *testing.T) {
	_, c, clk := newClockServer(t)
	var want []string
	for _, tbl := range []string{"lsa", "lsb"} {
		old := c.createTable(tbl, "KEYS_ONLY")
		clk.Advance(time.Second)
		c.ok("ddb", "UpdateTable", map[string]any{"TableName": tbl, "StreamSpecification": map[string]any{"StreamEnabled": false}})
		clk.Advance(time.Second)
		r := c.ok("ddb", "UpdateTable", map[string]any{"TableName": tbl, "StreamSpecification": map[string]any{"StreamEnabled": true, "StreamViewType": "KEYS_ONLY"}})
		want = append(want, getPath(r, "TableDescription.LatestStreamArn").(string), old)
		clk.Advance(time.Second)
	}
	list := func(limit int, table string) (got []string, pages int) {
		req := map[string]any{"Limit": limit}
		if table != "" {
			req["TableName"] = table
		}
		for {
			r := c.ok("streams", "ListStreams", req)
			pages++
			for _, s := range r["Streams"].([]any) {
				got = append(got, getPath(s, "StreamArn").(string))
			}
			last, ok := r["LastEvaluatedStreamArn"]
			if !ok {
				return got, pages
			}
			if last != got[len(got)-1] {
				t.Fatalf("LastEvaluatedStreamArn %v after %v", last, got)
			}
			req["ExclusiveStartStreamArn"] = last
		}
	}
	for limit, pages := range map[int]int{1: 5, 2: 3, 3: 2, 4: 2, 5: 1} {
		if got, n := list(limit, ""); fmt.Sprint(got) != fmt.Sprint(want) || n != pages {
			t.Errorf("Limit %d: %d pages, %v, want %d, %v", limit, n, got, pages, want)
		}
	}
	if got, _ := list(1, "lsb"); fmt.Sprint(got) != fmt.Sprint(want[2:]) {
		t.Errorf("TableName: %v, want %v", got, want[2:])
	}
	c.fails("streams", "ListStreams", map[string]any{"TableName": "lsa", "ExclusiveStartStreamArn": want[2]},
		"ValidationException", "One or more parameter values were invalid: ExclusiveStartStreamArn provided is invalid: "+want[2])
}

// TestIteratorOfAnotherAccount: an iterator that names a stream of another
// account is denied; any other string we did not issue is invalid, before the
// other members are looked at.
func TestIteratorOfAnotherAccount(t *testing.T) {
	_, c, _ := newClockServer(t)
	arn := c.createTable("foreign", "KEYS_ONLY")
	other := strings.Replace(arn, ":000000000000:", ":111122223333:", 1)
	if other == arn {
		t.Fatalf("account of %s", arn)
	}
	for _, it := range []string{other + "|1|abc", other + "|"} {
		status, r := c.call("streams", "GetRecords", map[string]any{"ShardIterator": it})
		if typ, _ := getPath(r, "__type").(string); status != 400 || !strings.HasSuffix(typ, "#AccessDeniedException") || getPath(r, "Message") != "Access is denied" {
			t.Errorf("%s: %d %v", it, status, r)
		}
	}
	for _, it := range []string{"", other, arn + "|1|abc", "x|1|abc", strings.Repeat("a", 3000), strings.Replace(other, "/stream/2026", "/stream/x026", 1) + "|1|a"} {
		c.fails("streams", "GetRecords", map[string]any{"ShardIterator": it, "Limit": 0}, "ValidationException", "Invalid ShardIterator")
	}
}

// TestPageBytes: the record that brings a page to 512 KB is its last, counting
// 436 bytes and the new item for each.
func TestPageBytes(t *testing.T) {
	_, c, _ := newClockServer(t)
	arn := c.createTable("pagebytes", "NEW_IMAGE")
	// An item of 128 KB - 436 bytes: four records make 512 KB exactly.
	fill := map[string]any{"d": map[string]any{"S": strings.Repeat("x", 128<<10-436-len("pk")-1-len("d"))}}
	for i := range 6 {
		c.put("pagebytes", fmt.Sprint(i), fill)
	}
	args := map[string]any{"StreamArn": arn, "ShardId": c.shards(arn, 100)[0].ID, "ShardIteratorType": "TRIM_HORIZON"}
	if got := c.keysFrom(args); got != "0 1 2 3" {
		t.Errorf("first page: %q", got)
	}
}

// TestDescribeStreamShardFilter: the order of the checks around ShardFilter.
func TestDescribeStreamShardFilter(t *testing.T) {
	_, c, _ := newClockServer(t)
	arn := c.createTable("filter", "KEYS_ONLY")
	id := c.shards(arn, 100)[0].ID
	children := map[string]any{"Type": "CHILD_SHARDS", "ShardId": id}
	unknown := strings.TrimSuffix(id, "0") + "9"
	const internal = "com.amazon.coral.service#InternalFailure"
	for _, tc := range []struct {
		req       map[string]any
		typ, want string
	}{
		{map[string]any{"ShardFilter": map[string]any{"ShardId": id}}, internal, ""},
		{map[string]any{"ShardFilter": map[string]any{}, "ExclusiveStartShardId": id, "Limit": 0}, internal, ""},
		{map[string]any{"ShardFilter": map[string]any{"Type": "CHILD_SHARDS"}}, "#InternalServerError", "Internal server error"},
		{map[string]any{"ShardFilter": map[string]any{"Type": "X", "ShardId": "abc"}, "Limit": 0}, "#ValidationException",
			"3 validation errors detected: Value at 'shardFilter.shardId' failed to satisfy constraint: Member must have length greater than or equal to 28; " +
				"Value at 'shardFilter.type' failed to satisfy constraint: Member must satisfy enum value set: [CHILD_SHARDS]; " +
				"Value at 'limit' failed to satisfy constraint: Member must have value greater than or equal to 1"},
		{map[string]any{"ShardFilter": children, "ExclusiveStartShardId": id}, "#ValidationException", streams.MsgShardFilterAndStart},
		{map[string]any{"ShardFilter": map[string]any{"Type": "CHILD_SHARDS", "ShardId": unknown}}, "#ResourceNotFoundException", streams.MsgShardDoesNotExist},
		{map[string]any{"ShardFilter": children, "Limit": 101}, "", ""},
		{map[string]any{"Limit": 101}, "#ValidationException", streams.MsgDescribeLimitMax},
	} {
		tc.req["StreamArn"] = arn
		_, r := c.call("streams", "DescribeStream", tc.req)
		typ, _ := getPath(r, "__type").(string)
		msg, _ := getPath(r, "message").(string)
		if !strings.HasSuffix(typ, tc.typ) || (tc.typ == "") != (typ == "") || msg != tc.want {
			t.Errorf("%v: %v", tc.req, r)
		}
	}
}
