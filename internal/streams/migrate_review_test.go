package streams_test

import (
	"context"
	"encoding/binary"
	"testing"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/keys"
	"github.com/qneyrat/dynafdb/internal/streams"
)

// Review: a table moved from a cluster whose versions are ahead of the
// target's (simulated by a fence versionstamp far above this cluster's
// read version), then split in the target. doc.go / migrate.go claim
// sequence numbers keep growing along the lineage "across any number of
// moves"; splitTx's newGen gives the child SeqOffset 0.
func TestReviewSplitAfterMoveKeepsLineageOrder(t *testing.T) {
	e := newServer(t, catalog.Config{}, streams.Config{Shards: 1, SplitThreshold: -1})
	c := client{rawClient{t, e.url}}
	arn := c.createTable("mvsplit", "KEYS_ONLY")
	c.put("mvsplit", "a", nil)

	ctx := context.Background()
	if _, err := e.cat.Mutate(ctx, "mvsplit", func(tr fdb.Transaction, tb *catalog.Table) error {
		rv, err := tr.GetReadVersion().Get()
		if err != nil {
			return err
		}
		var fence keys.Versionstamp
		binary.BigEndian.PutUint64(fence[:8], uint64(rv)+1<<40) // source cluster ahead
		return e.svc.MoveInTx(tr, tb, nil, fence)
	}); err != nil {
		t.Fatal(err)
	}
	c.put("mvsplit", "b", nil) // in the generation opened by the move
	if err := e.svc.Split(ctx, "mvsplit"); err != nil {
		t.Fatal(err)
	}
	c.put("mvsplit", "c", nil) // in a child of the split
	c.put("mvsplit", "d", nil)

	shards := c.shards(arn, 100)
	byID := map[string]shardDesc{}
	for _, s := range shards {
		byID[s.ID] = s
		t.Logf("shard %s parent %s start %s end %s", s.ID, s.Parent, s.Start, s.End)
	}
	for _, s := range shards {
		p, ok := byID[s.Parent]
		if !ok {
			continue
		}
		if !(s.Start > p.End) {
			t.Errorf("child %s StartingSequenceNumber %s <= parent %s EndingSequenceNumber %s", s.ID, s.Start, p.ID, p.End)
		}
		pr, _ := c.readShard(arn, p.ID, 100)
		cr, _ := c.readShard(arn, s.ID, 100)
		for _, x := range pr {
			for _, y := range cr {
				xs := getPath(x, "dynamodb.SequenceNumber").(string)
				ys := getPath(y, "dynamodb.SequenceNumber").(string)
				if !(ys > xs) {
					t.Errorf("record %s in child %s has sequence number <= record %s in parent %s", ys, s.ID, xs, p.ID)
				}
			}
		}
	}
}

// Review: AT/AFTER_SEQUENCE_NUMBER on a generation opened by a move (its
// sequence numbers carry SeqOffset): the exposed number must map back to
// the stored record.
func TestReviewMovedGenSeqRoundTrip(t *testing.T) {
	e := newServer(t, catalog.Config{}, streams.Config{Shards: 1, SplitThreshold: -1})
	c := client{rawClient{t, e.url}}
	arn := c.createTable("mvrt", "KEYS_ONLY")
	ctx := context.Background()
	if _, err := e.cat.Mutate(ctx, "mvrt", func(tr fdb.Transaction, tb *catalog.Table) error {
		rv, err := tr.GetReadVersion().Get()
		if err != nil {
			return err
		}
		var fence keys.Versionstamp
		binary.BigEndian.PutUint64(fence[:8], uint64(rv)+1<<40)
		return e.svc.MoveInTx(tr, tb, nil, fence)
	}); err != nil {
		t.Fatal(err)
	}
	c.put("mvrt", "b", nil)
	c.put("mvrt", "c", nil)
	shards := c.shards(arn, 100)
	moved := shards[len(shards)-1]
	recs, _ := c.readShard(arn, moved.ID, 100)
	if len(recs) != 2 {
		t.Fatalf("%d records in %s", len(recs), moved.ID)
	}
	first := getPath(recs[0], "dynamodb.SequenceNumber").(string)
	second := getPath(recs[1], "dynamodb.SequenceNumber").(string)
	if !(first > moved.Start) {
		t.Errorf("record %s not after StartingSequenceNumber %s", first, moved.Start)
	}
	read := func(typ, seq string) []string {
		r := c.ok("streams", "GetShardIterator", map[string]any{"StreamArn": arn, "ShardId": moved.ID, "ShardIteratorType": typ, "SequenceNumber": seq})
		g := c.ok("streams", "GetRecords", map[string]any{"ShardIterator": r["ShardIterator"]})
		var out []string
		for _, x := range g["Records"].([]any) {
			out = append(out, getPath(x, "dynamodb.SequenceNumber").(string))
		}
		return out
	}
	if got := read("AT_SEQUENCE_NUMBER", first); len(got) != 2 || got[0] != first || got[1] != second {
		t.Errorf("AT %s: %v", first, got)
	}
	if got := read("AFTER_SEQUENCE_NUMBER", first); len(got) != 1 || got[0] != second {
		t.Errorf("AFTER %s: %v", first, got)
	}
}
