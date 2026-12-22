package backup_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/qneyrat/dynafdb/internal/backup"
	"github.com/qneyrat/dynafdb/internal/types"
)

func (e *env) createSimple(name string) {
	e.t.Helper()
	_, err := e.client.CreateTable(context.Background(), &dynamodb.CreateTableInput{
		TableName: aws.String(name),
		AttributeDefinitions: []ddb.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: ddb.ScalarAttributeTypeS},
			{AttributeName: aws.String("g"), AttributeType: ddb.ScalarAttributeTypeS},
		},
		KeySchema: []ddb.KeySchemaElement{{AttributeName: aws.String("pk"), KeyType: ddb.KeyTypeHash}},
		GlobalSecondaryIndexes: []ddb.GlobalSecondaryIndex{{
			IndexName:  aws.String("byg"),
			KeySchema:  []ddb.KeySchemaElement{{AttributeName: aws.String("g"), KeyType: ddb.KeyTypeHash}},
			Projection: &ddb.Projection{ProjectionType: ddb.ProjectionTypeAll},
		}},
		BillingMode: ddb.BillingModePayPerRequest,
	})
	if err != nil {
		e.t.Fatal(err)
	}
}

// writer applies random puts, updates (ADD) and deletes on keys k0..k(n-1)
// and keeps the model: the last item it wrote per key (nil: deleted).
type writer struct {
	e     *env
	table string
	n     int
	mu    sync.Mutex
	model map[string]map[string]ddb.AttributeValue
	count atomic.Int64
}

func (w *writer) op(rng *rand.Rand, key string) error {
	ctx := context.Background()
	c := w.e.client
	k := map[string]ddb.AttributeValue{"pk": s(key)}
	switch rng.IntN(4) {
	case 0:
		if _, err := c.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: aws.String(w.table), Key: k}); err != nil {
			return err
		}
		w.set(key, nil)
	case 1:
		r, err := c.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: aws.String(w.table), Key: k,
			UpdateExpression:          aws.String("ADD c :one SET g = :g"),
			ExpressionAttributeValues: map[string]ddb.AttributeValue{":one": n("1"), ":g": s(fmt.Sprintf("g%d", rng.IntN(4)))},
			ReturnValues:              ddb.ReturnValueAllNew})
		if err != nil {
			return err
		}
		w.set(key, r.Attributes)
	default:
		pad := fmt.Sprint(rng.Int64())
		if rng.IntN(40) == 0 {
			pad = strings.Repeat(pad, 120_000/len(pad)) // a journal record in two chunks (old image too: three)
		}
		it := map[string]ddb.AttributeValue{"pk": s(key), "c": n(fmt.Sprint(rng.IntN(1000))), "pad": s(pad)}
		if rng.IntN(2) == 0 {
			it["g"] = s(fmt.Sprintf("g%d", rng.IntN(4)))
		}
		if _, err := c.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(w.table), Item: it}); err != nil {
			return err
		}
		w.set(key, it)
	}
	w.count.Add(1)
	return nil
}

func (w *writer) set(key string, it map[string]ddb.AttributeValue) {
	w.mu.Lock()
	w.model[key] = it
	w.mu.Unlock()
}

func (w *writer) snapshot() map[string]string {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := map[string]string{}
	for k, it := range w.model {
		if it != nil {
			out[keyOf(map[string]ddb.AttributeValue{"pk": s(k)})] = canon(it)
		}
	}
	return out
}

// run writes with g goroutines, each owning the keys i % g == its number
// (so the model follows each key's commit order), until stop is closed.
func (w *writer) run(g int, stop <-chan struct{}, errs chan<- error) *sync.WaitGroup {
	var wg sync.WaitGroup
	for gi := range g {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(gi), 7))
			for {
				select {
				case <-stop:
					return
				default:
				}
				i := gi + g*rng.IntN(w.n/g)
				if err := w.op(rng, fmt.Sprintf("k%04d", i)); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	return &wg
}

// TestBackupUnderConcurrentWrites takes an on-demand backup while writers
// keep putting, updating and deleting, with small copy steps so that the
// copy reads many versions: the backup must be the table at the
// CreateBackup commit, item by item. Writers are paused only around
// CreateBackup to know that state.
func TestBackupUnderConcurrentWrites(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{StepItems: 5, StepRecords: 3, Segments: 4})
	e.createSimple("cwt")
	w := &writer{e: e, table: "cwt", n: 400, model: map[string]map[string]ddb.AttributeValue{}}
	errs := make(chan error, 16)
	rng := rand.New(rand.NewPCG(1, 2))
	for i := range w.n {
		if err := w.op(rng, fmt.Sprintf("k%04d", i)); err != nil {
			t.Fatal(err)
		}
	}
	stop := make(chan struct{})
	wg := w.run(8, stop, errs)
	time.Sleep(200 * time.Millisecond)
	close(stop)
	wg.Wait()
	want := w.snapshot()
	diff(t, "table before the backup", e.scanAll("cwt"), want)

	cb, err := e.client.CreateBackup(ctx, &dynamodb.CreateBackupInput{TableName: aws.String("cwt"), BackupName: aws.String("during")})
	if err != nil {
		t.Fatal(err)
	}
	arn := *cb.BackupDetails.BackupArn
	before := w.count.Load()
	stop = make(chan struct{})
	wg = w.run(8, stop, errs)
	stopJobs := e.runner(4)
	deadline := time.Now().Add(60 * time.Second)
	for {
		d, err := e.client.DescribeBackup(ctx, &dynamodb.DescribeBackupInput{BackupArn: aws.String(arn)})
		if err != nil {
			t.Fatal(err)
		}
		if d.BackupDescription.BackupDetails.BackupStatus == ddb.BackupStatusAvailable {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("backup not AVAILABLE in 60 s")
		}
		time.Sleep(20 * time.Millisecond)
	}
	close(stop)
	wg.Wait()
	stopJobs()
	select {
	case err := <-errs:
		t.Fatal(err)
	default:
	}
	during := w.count.Load() - before
	t.Logf("%d writes while the backup was taken", during)
	if during < 50 {
		t.Fatalf("only %d writes during the backup: the test checked little", during)
	}

	// The backup read directly (export's path) has the same item count.
	count := 0
	if err := e.srv.Backup().ReadBackup(ctx, arn, func(types.Item) error { count++; return nil }); err != nil {
		t.Fatal(err)
	}
	if count != len(want) {
		t.Fatalf("ReadBackup: %d items, want %d", count, len(want))
	}
	if _, err := e.client.RestoreTableFromBackup(ctx, &dynamodb.RestoreTableFromBackupInput{BackupArn: aws.String(arn), TargetTableName: aws.String("cwr")}); err != nil {
		t.Fatal(err)
	}
	e.runJobs()
	diff(t, "restored backup", e.scanAll("cwr"), want)
	checkGSI(t, e, "cwr", want)

	// The capture is over: the maintenance job clears the journal.
	tb, err := e.cat.Get(ctx, "cwt")
	if err != nil {
		t.Fatal(err)
	}
	if n, err := backup.JournalKeys(ctx, e.srv.Backup(), tb.ID); err != nil || n == 0 {
		t.Fatalf("journal before maintenance: %d keys, %v", n, err)
	}
	if _, ok := tb.Ext[backup.ExtName]; ok {
		t.Fatalf("capture still in the descriptor: %s", tb.Ext[backup.ExtName])
	}
	if _, err := e.q.Enqueue(ctx, backup.KindMaintain, nil, nil); err != nil {
		t.Fatal(err)
	}
	e.runJobs()
	if n, err := backup.JournalKeys(ctx, e.srv.Backup(), tb.ID); err != nil || n != 0 {
		t.Fatalf("journal after maintenance: %d keys, %v", n, err)
	}
}

// checkGSI checks that the GSI byg of table serves exactly the items of
// want that have g.
func checkGSI(t *testing.T, e *env, table string, want map[string]string) {
	t.Helper()
	for g := range 4 {
		gv := fmt.Sprintf("g%d", g)
		var exp []string
		for _, it := range want {
			if strings.Contains(it, `"g":{"S":"`+gv+`"}`) {
				exp = append(exp, it)
			}
		}
		got := e.queryIndex(table, "byg", "g", gv)
		sort.Strings(exp)
		sort.Strings(got)
		if strings.Join(got, "\n") != strings.Join(exp, "\n") {
			t.Fatalf("GSI %s of %s: %d items, want %d", gv, table, len(got), len(exp))
		}
	}
}
