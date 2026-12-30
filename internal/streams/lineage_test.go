package streams_test

import (
	"context"
	"encoding/binary"
	"fmt"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/streams"
)

// moveAhead simulates a move of table into this cell from a cluster whose
// versions are ahead of this one by ahead (the fence versionstamp is that
// far above this cluster's read version). As a real fence's commit, it is
// above every record already written: commit version rv+ahead+1, since a
// record committed at rv itself may have any batch order (other
// transactions of the same commit batch, under load), above a fence at
// (rv, 0).
func moveAhead(t *testing.T, e *testEnv, table string, ahead uint64) {
	t.Helper()
	if _, err := e.cat.Mutate(context.Background(), table, func(tr fdb.Transaction, tb *catalog.Table) error {
		rv, err := tr.GetReadVersion().Get()
		if err != nil {
			return err
		}
		var fence keys.Versionstamp
		binary.BigEndian.PutUint64(fence[:8], uint64(rv)+ahead+1)
		return e.svc.MoveInTx(tr, tb, nil, fence)
	}); err != nil {
		t.Fatal(err)
	}
}

// checkLineage checks that sequence numbers grow along the lineage: a
// child's StartingSequenceNumber is above its parent's
// EndingSequenceNumber, and every record lies within its shard's range,
// above the records of its ancestors. It returns the number of records.
func checkLineage(t *testing.T, c client, arn string) int {
	t.Helper()
	shards := c.shards(arn, 100)
	byID := map[string]shardDesc{}
	seqs := map[string][]string{}
	n := 0
	for _, s := range shards {
		byID[s.ID] = s
		recs, _ := c.readShard(arn, s.ID, 100)
		prev := ""
		for _, r := range recs {
			seq := getPath(r, "dynamodb.SequenceNumber").(string)
			if seq <= s.Start || (s.End != "" && seq > s.End) || seq <= prev {
				t.Errorf("record %s of %s out of order or outside %s..%s (previous %s)", seq, s.ID, s.Start, s.End, prev)
			}
			prev = seq
			seqs[s.ID] = append(seqs[s.ID], seq)
		}
		// A closed shard ends at its last record, or where it started.
		if last := max(prev, s.Start); s.End != "" && s.End != last {
			t.Errorf("%s ends at %s, want %s", s.ID, s.End, last)
		}
		n += len(recs)
	}
	for _, s := range shards {
		for p, ok := byID[s.Parent]; ok; p, ok = byID[p.Parent] {
			if p.End == "" || s.Start <= p.End {
				t.Errorf("%s starts at %s, not after the end %q of its ancestor %s", s.ID, s.Start, p.End, p.ID)
			}
			for _, x := range seqs[p.ID] {
				for _, y := range seqs[s.ID] {
					if y <= x {
						t.Errorf("record %s of %s not after record %s of its ancestor %s", y, s.ID, x, p.ID)
					}
				}
			}
		}
	}
	return n
}

// TestSplitChildStartsAfterParentEnd: the parent's end and the child's
// start boundaries share the split's commit; the child's must still be the
// greater one.
func TestSplitChildStartsAfterParentEnd(t *testing.T) {
	e := newServer(t, catalog.Config{}, streams.Config{Shards: 1, SplitThreshold: -1})
	c := client{rawClient{t, e.url}}
	arn := c.createTable("splitbound", "KEYS_ONLY")
	c.put("splitbound", "a", nil)
	if err := e.svc.Split(context.Background(), "splitbound"); err != nil {
		t.Fatal(err)
	}
	c.put("splitbound", "b", nil)
	if n := checkLineage(t, c, arn); n != 2 {
		t.Fatalf("%d records", n)
	}
}

// TestSplitAfterMoveKeepsOffset: the children of a generation opened by a
// move (whose sequence numbers carry an offset) keep growing after it,
// through splits and a second move that reads a split child's offset; AT
// and AFTER_SEQUENCE_NUMBER map the shown numbers back to the records.
func TestSplitAfterMoveKeepsOffset(t *testing.T) {
	e := newServer(t, catalog.Config{}, streams.Config{Shards: 1, SplitThreshold: -1})
	c := client{rawClient{t, e.url}}
	ctx := context.Background()
	const tbl = "mvlineage"
	arn := c.createTable(tbl, "KEYS_ONLY")
	n := 0
	put := func() {
		c.put(tbl, fmt.Sprintf("k%d", n), nil)
		n++
	}
	split := func() {
		if err := e.svc.Split(ctx, tbl); err != nil {
			t.Fatal(err)
		}
	}
	put()
	moveAhead(t, e, tbl, 1<<40)
	put()
	split()
	put()
	put()
	split()
	put()
	put()
	moveAhead(t, e, tbl, 3<<40)
	put()
	split()
	for range 8 {
		put()
	}
	if got := checkLineage(t, c, arn); got != n {
		t.Fatalf("%d records, %d written", got, n)
	}

	// The last generation: 8 shards, children of a split after a move.
	shards := c.shards(arn, 100)
	var target, parent shardDesc
	var recs []map[string]any
	for _, s := range shards {
		if s.End != "" {
			continue
		}
		if r, _ := c.readShard(arn, s.ID, 100); len(r) >= 2 {
			target, recs = s, r
			break
		}
	}
	if recs == nil {
		t.Fatal("no open shard with two records")
	}
	for _, s := range shards {
		if s.ID == target.Parent {
			parent = s
		}
	}
	first := getPath(recs[0], "dynamodb.SequenceNumber").(string)
	second := getPath(recs[1], "dynamodb.SequenceNumber").(string)
	read := func(typ, seq string) []string {
		r := c.ok("streams", "GetShardIterator", map[string]any{"StreamArn": arn, "ShardId": target.ID, "ShardIteratorType": typ, "SequenceNumber": seq})
		g := c.ok("streams", "GetRecords", map[string]any{"ShardIterator": r["ShardIterator"]})
		var out []string
		for _, x := range g["Records"].([]any) {
			out = append(out, getPath(x, "dynamodb.SequenceNumber").(string))
		}
		return out
	}
	if got := read("AT_SEQUENCE_NUMBER", first); len(got) != len(recs) || got[0] != first || got[1] != second {
		t.Errorf("AT %s: %v", first, got)
	}
	if got := read("AFTER_SEQUENCE_NUMBER", first); len(got) != len(recs)-1 || got[0] != second {
		t.Errorf("AFTER %s: %v", first, got)
	}
	if got := read("AT_SEQUENCE_NUMBER", target.Start); len(got) != len(recs) || got[0] != first {
		t.Errorf("AT StartingSequenceNumber %s: %v", target.Start, got)
	}
	// The parent's end, and a number below the offset, come before the
	// shard: read from its first record.
	for _, seq := range []string{parent.End, fmt.Sprintf("%029d", 1)} {
		for _, typ := range []string{"AT_SEQUENCE_NUMBER", "AFTER_SEQUENCE_NUMBER"} {
			if got := read(typ, seq); len(got) != len(recs) || got[0] != first {
				t.Errorf("%s %s: %v", typ, seq, got)
			}
		}
	}
}

// TestLineageMoveSplitMoveSplit: move from a cluster far ahead, split,
// move again between clusters at the same versions (the move's offset
// must start from the split child's inherited one), split again.
func TestLineageMoveSplitMoveSplit(t *testing.T) {
	e := newServer(t, catalog.Config{}, streams.Config{Shards: 1, SplitThreshold: -1})
	c := client{rawClient{t, e.url}}
	ctx := context.Background()
	arn := c.createTable("chain", "KEYS_ONLY")
	n := 0
	put := func(k int) {
		for range k {
			c.put("chain", fmt.Sprint(n), nil)
			n++
		}
	}
	put(2)
	moveAhead(t, e, "chain", 1<<40)
	put(2)
	if err := e.svc.Split(ctx, "chain"); err != nil {
		t.Fatal(err)
	}
	put(4)
	moveAhead(t, e, "chain", 0)
	put(4)
	if err := e.svc.Split(ctx, "chain"); err != nil {
		t.Fatal(err)
	}
	put(8)
	if got := checkLineage(t, c, arn); got != n {
		t.Fatalf("%d records, %d written", got, n)
	}
	if sh := c.shards(arn, 100); len(sh) != 1+1+2+2+4 {
		t.Fatalf("%d shards", len(sh))
	}
}

// TestSplitChildSeqRoundTrip: AT/AFTER_SEQUENCE_NUMBER on a split child
// that inherited a move's offset map back to the stored records.
func TestSplitChildSeqRoundTrip(t *testing.T) {
	e := newServer(t, catalog.Config{}, streams.Config{Shards: 1, SplitThreshold: -1})
	c := client{rawClient{t, e.url}}
	arn := c.createTable("childrt", "KEYS_ONLY")
	moveAhead(t, e, "childrt", 1<<40)
	if err := e.svc.Split(context.Background(), "childrt"); err != nil {
		t.Fatal(err)
	}
	for k := range 16 {
		c.put("childrt", fmt.Sprint(k), nil)
	}
	if got := checkLineage(t, c, arn); got != 16 {
		t.Fatalf("%d records, 16 written", got)
	}
	shards := c.shards(arn, 100)
	var child shardDesc
	var seqs []string
	for _, s := range shards[len(shards)-2:] {
		recs, _ := c.readShard(arn, s.ID, 100)
		if len(recs) >= 2 {
			child = s
			for _, r := range recs {
				seqs = append(seqs, getPath(r, "dynamodb.SequenceNumber").(string))
			}
			break
		}
	}
	if seqs == nil {
		t.Fatal("no child shard with two records")
	}
	read := func(typ, seq string) []string {
		r := c.ok("streams", "GetShardIterator", map[string]any{"StreamArn": arn, "ShardId": child.ID, "ShardIteratorType": typ, "SequenceNumber": seq})
		g := c.ok("streams", "GetRecords", map[string]any{"ShardIterator": r["ShardIterator"]})
		var out []string
		for _, x := range g["Records"].([]any) {
			out = append(out, getPath(x, "dynamodb.SequenceNumber").(string))
		}
		return out
	}
	if got := read("AT_SEQUENCE_NUMBER", seqs[0]); fmt.Sprint(got) != fmt.Sprint(seqs) {
		t.Errorf("AT %s: %v, want %v", seqs[0], got, seqs)
	}
	if got := read("AFTER_SEQUENCE_NUMBER", seqs[0]); fmt.Sprint(got) != fmt.Sprint(seqs[1:]) {
		t.Errorf("AFTER %s: %v, want %v", seqs[0], got, seqs[1:])
	}
}

// TestAutoSplitAfterMove: the purge job's automatic split of a generation
// opened by a move keeps the lineage growing (it goes through splitTx too).
func TestAutoSplitAfterMove(t *testing.T) {
	clk := &clock{t: time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)}
	e := newServer(t, catalog.Config{Now: clk.Now}, streams.Config{Shards: 1, Now: clk.Now, SplitThreshold: 5})
	e.eng.Now = clk.Now
	c := client{rawClient{t, e.url}}
	arn := c.createTable("hotmv", "KEYS_ONLY")
	c.put("hotmv", "before", nil)
	moveAhead(t, e, "hotmv", 1<<40)
	clk.Advance(time.Minute)
	for k := range 8 {
		c.put("hotmv", fmt.Sprint(k), nil)
	}
	clk.Advance(time.Minute)
	runPurge(t, e)
	for k := range 8 {
		c.put("hotmv", fmt.Sprint(k), map[string]any{"x": map[string]any{"S": "y"}})
	}
	if got := checkLineage(t, c, arn); got != 17 {
		t.Fatalf("%d records, 17 written", got)
	}
	if sh := c.shards(arn, 100); len(sh) != 1+1+2 {
		t.Fatalf("no automatic split: %+v", sh)
	}
}
