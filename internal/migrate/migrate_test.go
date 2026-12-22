package migrate_test

import (
	"context"
	"fmt"
	"math/big"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/migrate"
	"github.com/qneyrat/dynafdb/internal/placement"
)

func waitFor(t testing.TB, what string, d time.Duration, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func seqInt(s string) *big.Int {
	n, _ := new(big.Int).SetString(s, 10)
	return n
}

// shards returns the shards of the stream of table.
func shards(t testing.TB, url, arn string) []map[string]any {
	d := must(t, url, "DescribeStream", map[string]any{"StreamArn": arn})
	var out []map[string]any
	for _, s := range d["StreamDescription"].(map[string]any)["Shards"].([]any) {
		out = append(out, s.(map[string]any))
	}
	return out
}

// readShard reads a shard from TRIM_HORIZON to its end (closed) or to an
// empty page (open), and returns its records.
func readShard(t testing.TB, url, arn, shard string) []map[string]any {
	it := must(t, url, "GetShardIterator", map[string]any{"StreamArn": arn, "ShardId": shard, "ShardIteratorType": "TRIM_HORIZON"})["ShardIterator"]
	var out []map[string]any
	for it != nil {
		r := must(t, url, "GetRecords", map[string]any{"ShardIterator": it})
		recs := r["Records"].([]any)
		for _, x := range recs {
			out = append(out, x.(map[string]any))
		}
		it = r["NextShardIterator"]
		if len(recs) == 0 {
			break
		}
	}
	return out
}

func TestMoveBasic(t *testing.T) {
	e := newEnv(t, envOpts{})
	ctx := context.Background()
	const tb = "mv_basic"
	must(t, e.url, "CreateTable", tableBody(tb))
	must(t, e.url, "UpdateTimeToLive", map[string]any{"TableName": tb, "TimeToLiveSpecification": map[string]any{"Enabled": true, "AttributeName": "exp"}})
	far := time.Now().Add(240 * time.Hour).Unix()
	for i := 0; i < 300; i++ {
		it := map[string]any{"pk": S(fmt.Sprintf("p%d", i%17)), "sk": N(i), "g": S(fmt.Sprintf("g%d", i%5)), "l": N(1000 - i), "v": S("x")}
		if i%3 == 0 {
			it["exp"] = N(int(far))
		}
		must(t, e.url, "PutItem", map[string]any{"TableName": tb, "Item": it})
	}
	must(t, e.url, "UpdateContinuousBackups", map[string]any{"TableName": tb, "PointInTimeRecoverySpecification": map[string]any{"PointInTimeRecoveryEnabled": true}})
	bk := must(t, e.url, "CreateBackup", map[string]any{"TableName": tb, "BackupName": "before"})
	barn := bk["BackupDetails"].(map[string]any)["BackupArn"].(string)
	waitFor(t, "backup available", time.Minute, func() bool {
		d := must(t, e.url, "DescribeBackup", map[string]any{"BackupArn": barn})
		return d["BackupDescription"].(map[string]any)["BackupDetails"].(map[string]any)["BackupStatus"] == "AVAILABLE"
	})
	// A transaction with a token, before the move.
	txReq := map[string]any{"ClientRequestToken": "tok-1", "TransactItems": []any{map[string]any{"Update": map[string]any{
		"TableName": tb, "Key": map[string]any{"pk": S("ctr"), "sk": N(0)},
		"UpdateExpression": "ADD c :one", "ExpressionAttributeValues": map[string]any{":one": N(1)}}}}}
	first := must(t, e.url, "TransactWriteItems", txReq)

	before := must(t, e.url, "DescribeTable", map[string]any{"TableName": tb})["Table"].(map[string]any)
	sarn := before["LatestStreamArn"].(string)
	oldShards := shards(t, e.url, sarn)
	oldRecs := map[string]int{}
	for _, s := range oldShards {
		oldRecs[s["ShardId"].(string)] = len(readShard(t, e.url, sarn, s["ShardId"].(string)))
	}
	if cellOf(t, e.dir, tb).Cell != "a" {
		t.Fatal("table not in a")
	}

	r := e.migrateNow(t, tb, "b")
	t.Logf("move: items %d bytes %d rounds %v drained %d tokens %d stream bytes %d fence %d ms", r.Items, r.Bytes, r.Rounds, r.Drained, r.Tokens, r.StreamBytes, r.FenceMs)
	if r.Tokens != 1 {
		t.Errorf("tokens copied: %d, want 1", r.Tokens)
	}
	en := cellOf(t, e.dir, tb)
	if en.Cell != "b" || en.State != placement.StateBound || en.Epoch <= r.Epoch {
		t.Fatalf("directory after the move: %+v", en)
	}

	after := must(t, e.url, "DescribeTable", map[string]any{"TableName": tb})["Table"].(map[string]any)
	for _, k := range []string{"TableId", "TableArn", "LatestStreamArn", "LatestStreamLabel", "ItemCount", "KeySchema", "AttributeDefinitions", "BillingModeSummary", "StreamSpecification", "CreationDateTime"} {
		if !reflect.DeepEqual(before[k], after[k]) {
			t.Errorf("%s: %v before, %v after", k, before[k], after[k])
		}
	}
	for _, k := range []string{"GlobalSecondaryIndexes", "LocalSecondaryIndexes"} {
		b0, _ := before[k].([]any)
		a0, _ := after[k].([]any)
		if len(b0) != len(a0) {
			t.Errorf("%s: %v before, %v after", k, b0, a0)
		}
	}
	if got := must(t, e.url, "DescribeTimeToLive", map[string]any{"TableName": tb})["TimeToLiveDescription"].(map[string]any)["TimeToLiveStatus"]; got != "ENABLED" {
		t.Errorf("TTL after the move: %v", got)
	}
	tags := must(t, e.url, "ListTagsOfResource", map[string]any{"ResourceArn": after["TableArn"]})["Tags"].([]any)
	if len(tags) != 1 {
		t.Errorf("tags after the move: %v", tags)
	}
	cb := must(t, e.url, "DescribeContinuousBackups", map[string]any{"TableName": tb})
	if s := cb["ContinuousBackupsDescription"].(map[string]any)["PointInTimeRecoveryDescription"].(map[string]any)["PointInTimeRecoveryStatus"]; s != "ENABLED" {
		t.Errorf("PITR after the move: %v", s)
	}

	// Items, GSI and LSI.
	for i := 0; i < 300; i++ {
		g := must(t, e.url, "GetItem", map[string]any{"TableName": tb, "Key": map[string]any{"pk": S(fmt.Sprintf("p%d", i%17)), "sk": N(i)}, "ConsistentRead": true})
		if g["Item"] == nil {
			t.Fatalf("item %d missing after the move", i)
		}
	}
	q := must(t, e.url, "Query", map[string]any{"TableName": tb, "IndexName": "byG", "KeyConditionExpression": "g = :g", "ExpressionAttributeValues": map[string]any{":g": S("g3")}})
	if q["Count"].(float64) != 60 {
		t.Errorf("GSI query: %v items, want 60", q["Count"])
	}
	ql := must(t, e.url, "Query", map[string]any{"TableName": tb, "IndexName": "byL", "KeyConditionExpression": "pk = :p", "ExpressionAttributeValues": map[string]any{":p": S("p0")}})
	if ql["Count"].(float64) != 18 {
		t.Errorf("LSI query: %v items, want 18", ql["Count"])
	}

	// The token: same request answered as before, nothing applied twice;
	// another request with the token refused.
	again := must(t, e.url, "TransactWriteItems", txReq)
	if !reflect.DeepEqual(first, again) {
		t.Errorf("token replay: %v, first %v", again, first)
	}
	ctr := must(t, e.url, "GetItem", map[string]any{"TableName": tb, "Key": map[string]any{"pk": S("ctr"), "sk": N(0)}, "ConsistentRead": true})
	if c := ctr["Item"].(map[string]any)["c"].(map[string]any)["N"]; c != "1" {
		t.Errorf("counter after the token replay: %v, want 1", c)
	}
	other := map[string]any{"ClientRequestToken": "tok-1", "TransactItems": []any{map[string]any{"Put": map[string]any{"TableName": tb, "Item": map[string]any{"pk": S("z"), "sk": N(1)}}}}}
	if st, m := call(t, e.url, "TransactWriteItems", other); st != 400 || errName(m) != "IdempotentParameterMismatchException" {
		t.Errorf("token reused for another request: %d %v", st, m)
	}

	// The stream: same ARN, old shards closed with their records, children
	// with larger sequence numbers.
	must(t, e.url, "PutItem", map[string]any{"TableName": tb, "Item": map[string]any{"pk": S("new"), "sk": N(1), "v": S("after")}})
	newShards := shards(t, e.url, sarn)
	if len(newShards) != 2*len(oldShards) {
		t.Fatalf("shards after the move: %d, before %d", len(newShards), len(oldShards))
	}
	byID := map[string]map[string]any{}
	for _, s := range newShards {
		byID[s["ShardId"].(string)] = s
	}
	var after1 int
	for _, s := range newShards {
		id := s["ShardId"].(string)
		rng := s["SequenceNumberRange"].(map[string]any)
		if n, old := oldRecs[id]; old {
			if rng["EndingSequenceNumber"] == nil {
				t.Errorf("old shard %s not closed", id)
			}
			if got := len(readShard(t, e.url, sarn, id)); got != n {
				t.Errorf("old shard %s: %d records after the move, %d before", id, got, n)
			}
			continue
		}
		parent := byID[s["ParentShardId"].(string)]
		if parent == nil {
			t.Fatalf("child %s without parent", id)
		}
		pend := seqInt(parent["SequenceNumberRange"].(map[string]any)["EndingSequenceNumber"].(string))
		cstart := seqInt(rng["StartingSequenceNumber"].(string))
		if cstart.Cmp(pend) <= 0 {
			t.Errorf("child %s starts at %s, parent ends at %s", id, cstart, pend)
		}
		for _, rec := range readShard(t, e.url, sarn, id) {
			after1++
			sq := seqInt(rec["dynamodb"].(map[string]any)["SequenceNumber"].(string))
			if sq.Cmp(pend) <= 0 {
				t.Errorf("record %s of child %s below its parent's end %s", sq, id, pend)
			}
		}
	}
	if after1 != 1 {
		t.Errorf("records in the children: %d, want 1", after1)
	}

	// Backups stay in the old cell, readable and restorable.
	if d := must(t, e.url, "DescribeBackup", map[string]any{"BackupArn": barn}); d["BackupDescription"] == nil {
		t.Error("backup not described after the move")
	}
	lb := must(t, e.url, "ListBackups", map[string]any{"TableName": tb})
	if n := len(lb["BackupSummaries"].([]any)); n != 1 {
		t.Errorf("ListBackups after the move: %d", n)
	}
	must(t, e.url, "RestoreTableFromBackup", map[string]any{"BackupArn": barn, "TargetTableName": tb + "_r"})
	waitFor(t, "restore", time.Minute, func() bool {
		d := must(t, e.url, "DescribeTable", map[string]any{"TableName": tb + "_r"})
		return d["Table"].(map[string]any)["TableStatus"] == "ACTIVE"
	})
	if c := must(t, e.url, "Scan", map[string]any{"TableName": tb + "_r", "Select": "COUNT"})["Count"].(float64); c != 300 {
		t.Errorf("restored table: %v items, want 300", c)
	}

	// ListTables: once.
	lt := must(t, e.url, "ListTables", map[string]any{})["TableNames"].([]any)
	var names []string
	for _, n := range lt {
		names = append(names, n.(string))
	}
	sort.Strings(names)
	if !reflect.DeepEqual(names, []string{tb, tb + "_r"}) {
		t.Errorf("ListTables: %v", names)
	}

	// The source's copy goes after the grace period.
	id := after["TableId"].(string)
	waitFor(t, "source cleanup", time.Minute, func() bool {
		ok, err := fdbx.Read(ctx, e.a.db, func(tr fdb.ReadTransaction) (bool, error) { return e.a.srv.Catalog.PrefixExists(tr, id) })
		return err == nil && !ok
	})
	_ = migrate.StateDone
}
