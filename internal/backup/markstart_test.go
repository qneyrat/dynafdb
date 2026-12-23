package backup_test

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/qneyrat/dynafdb/internal/backup"
)

// The maintenance searches a legacy state's LogStart one journal shard
// per step (a busy table's sixteen searches in one transaction could
// outrun its limits at every attempt), and writes it only if the state
// still needs it at the end: a restore that pinned the journal during the
// search keeps the state without LogStart until a later pass.
func TestPITRLegacyStartSearchedStepwise(t *testing.T) {
	ctx := context.Background()
	const lease = 10 * time.Second
	e := newEnv(t, backup.Config{Day: 20 * time.Second, CompactEvery: time.Hour, LatestLag: time.Second, CutMargin: 2 * time.Second, ReadPinLease: lease})
	e.createSimple("stepw")
	e.enablePITR("stepw", 1)
	e.runOnly(backup.KindBaseCopy)
	for _, pk := range []string{"a", "b", "c"} {
		if _, err := e.client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("stepw"),
			Item: map[string]ddb.AttributeValue{"pk": s(pk)}}); err != nil {
			t.Fatal(err)
		}
	}
	tb, err := e.cat.Get(ctx, "stepw")
	if err != nil {
		t.Fatal(err)
	}
	bk := e.srv.Backup()
	if err := backup.ForgetHistoryStart(ctx, bk, tb.ID); err != nil {
		t.Fatal(err)
	}
	e.clock.Add(3 * time.Second)

	var mu sync.Mutex
	var shards []int
	var pinOnce sync.Once
	backup.AfterMarkShard(bk, func(shard int) {
		mu.Lock()
		if !slices.Contains(shards, shard) {
			shards = append(shards, shard)
		}
		mu.Unlock()
		if shard == 5 {
			pinOnce.Do(func() {
				if _, err := backup.PinForRead(ctx, bk, tb.ID, false); err != nil {
					t.Error(err)
				}
			})
		}
	})
	defer backup.AfterMarkShard(bk, nil)
	all := make([]int, backup.LogShards)
	for i := range all {
		all[i] = i
	}

	e.maintain()
	if !slices.Equal(shards, all) {
		t.Fatalf("shards searched: %v", shards)
	}
	if ok, err := backup.HasHistoryStart(ctx, bk, tb.ID); err != nil || ok {
		t.Fatalf("LogStart set although a read pinned the journal during the search: %v %v", ok, err)
	}

	// The pin's lease runs out: the next pass removes it, searches again
	// and sets LogStart.
	e.clock.Add(lease + time.Second)
	shards = nil
	e.maintain()
	if !slices.Equal(shards, all) {
		t.Fatalf("second pass, shards searched: %v", shards)
	}
	if ok, err := backup.HasHistoryStart(ctx, bk, tb.ID); err != nil || !ok {
		t.Fatalf("LogStart not set after the pin expired: %v %v", ok, err)
	}
}
