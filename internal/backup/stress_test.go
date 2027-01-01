package backup_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/qneyrat/dynafdb/internal/backup"
	"github.com/qneyrat/dynafdb/internal/fdbx"
	"github.com/qneyrat/dynafdb/internal/jobs"
)

// stressLog receives the server's warnings (newEnv).
var stressLog io.Writer = io.Discard

type testWriter struct{ t *testing.T }

func (w testWriter) Write(b []byte) (int, error) { w.t.Logf("%s", b); return len(b), nil }

// Transfers between accounts (TransactWriteItems,
// some deleting the source account, and ExecuteTransaction, some with a
// token sent twice through the other operation) while on-demand backups,
// point-in-time restores and compactions run on workers that are stopped and
// replaced, with unknown results, timeouts, conflicts and restarts injected
// in every commit loop of the cell. The total of the table, of every backup
// and of every restored point must be the initial one, and the last point
// must be the table.
func TestBackupPITRStress(t *testing.T) {
	if os.Getenv("DYNAFDB_STRESS") == "" {
		t.Skip("DYNAFDB_STRESS not set (docs/dev.md)")
	}
	ctx := context.Background()
	stressLog = testWriter{t}
	defer func() { stressLog = io.Discard }()
	const margin = 2500 * time.Millisecond
	e := newEnv(t, backup.Config{Now: time.Now, LatestLag: margin, CutMargin: margin, Day: 5 * time.Second,
		CompactEvery: 500 * time.Millisecond, MaintainEvery: 300 * time.Millisecond, StepItems: 5, StepRecords: 7, Segments: 4})
	e.eng.Now = time.Now
	e.createSimple("str")
	const accounts, initial = 60, 1000
	for i := range accounts {
		if _, err := e.client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("str"),
			Item: map[string]ddb.AttributeValue{"pk": s(fmt.Sprintf("a%02d", i)), "bal": n(fmt.Sprint(initial))}}); err != nil {
			t.Fatal(err)
		}
	}
	e.enablePITR("str", 1)

	f := &fdbx.Faults{}
	e.db.SetFaults(f)
	stop := make(chan struct{})
	var bgwg, wg sync.WaitGroup
	stopBg := make(chan struct{})
	bgwg.Add(1)
	go func() { // faults
		defer bgwg.Done()
		rng := rand.New(rand.NewPCG(5, 6))
		for {
			select {
			case <-stopBg:
				return
			case <-time.After(time.Duration(rng.IntN(40)) * time.Millisecond):
			}
			switch rng.IntN(5) {
			case 0, 1:
				f.UnknownNext(1)
			case 2:
				f.ConflictNext(1)
			case 3:
				f.TimeoutAfterCommitNext(1)
			case 4:
				f.RestartNext(1)
			}
		}
	}()
	for w := range 3 { // workers that die
		bgwg.Add(1)
		go func() {
			defer bgwg.Done()
			rng := rand.New(rand.NewPCG(uint64(w), 3))
			for i := 0; ; i++ {
				c, cancel := context.WithCancel(ctx)
				r := &jobs.Runner{Queue: e.q, Registry: e.reg, Owner: fmt.Sprintf("w%d-%d", w, i), Concurrency: 2, Poll: 20 * time.Millisecond, Lease: 700 * time.Millisecond}
				done := make(chan struct{})
				go func() { _ = r.Run(c); close(done) }()
				over := false
				select {
				case <-stopBg:
					over = true
				case <-time.After(time.Duration(300+rng.IntN(1500)) * time.Millisecond):
				}
				cancel()
				<-done
				if over {
					return
				}
			}
		}()
	}

	var moves, cancels, other, slow atomic.Int64
	for g := range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(g), 99))
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				a, b := fmt.Sprintf("a%02d", rng.IntN(accounts)), fmt.Sprintf("a%02d", rng.IntN(accounts))
				if a == b {
					continue
				}
				x := fmt.Sprint(1 + rng.IntN(9))
				upd := func(k, v string) ddb.TransactWriteItem {
					return ddb.TransactWriteItem{Update: &ddb.Update{TableName: aws.String("str"), Key: map[string]ddb.AttributeValue{"pk": s(k)},
						UpdateExpression: aws.String("ADD bal :v"), ExpressionAttributeValues: map[string]ddb.AttributeValue{":v": n(v)}}}
				}
				start := time.Now()
				var err error
				switch rng.IntN(4) {
				case 0: // delete a, its balance to b
					r, gerr := e.client.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("str"), Key: map[string]ddb.AttributeValue{"pk": s(a)}, ConsistentRead: aws.Bool(true)})
					if gerr != nil || r.Item == nil {
						continue
					}
					bal := r.Item["bal"].(*ddb.AttributeValueMemberN).Value
					_, err = e.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []ddb.TransactWriteItem{
						{Delete: &ddb.Delete{TableName: aws.String("str"), Key: map[string]ddb.AttributeValue{"pk": s(a)}, ConditionExpression: aws.String("bal = :b"),
							ExpressionAttributeValues: map[string]ddb.AttributeValue{":b": n(bal)}}},
						upd(b, bal)}})
				case 1: // PartiQL, replayed with its token
					tok := fmt.Sprintf("t%d-%d", g, i)
					in := &dynamodb.ExecuteTransactionInput{ClientRequestToken: &tok, TransactStatements: []ddb.ParameterizedStatement{
						{Statement: aws.String(fmt.Sprintf("UPDATE str SET bal = bal - %s WHERE pk = '%s'", x, a))},
						{Statement: aws.String(fmt.Sprintf("UPDATE str SET bal = bal + %s WHERE pk = '%s'", x, b))}}}
					if _, err = e.client.ExecuteTransaction(ctx, in); err == nil {
						_, err = e.client.ExecuteTransaction(ctx, in)
					}
				default:
					_, err = e.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []ddb.TransactWriteItem{upd(a, "-"+x), upd(b, x)}})
				}
				if time.Since(start) > margin {
					slow.Add(1)
				}
				switch c, _ := apiErr(err); c {
				case "":
					moves.Add(1)
				case "TransactionCanceledException":
					cancels.Add(1)
				default:
					other.Add(1)
					t.Logf("transfer: %v", err)
				}
			}
		}()
	}

	total := func(table string) (int, int) {
		sum, count := 0, 0
		for _, it := range e.scanAll(table) {
			var m map[string]map[string]string
			if err := json.Unmarshal([]byte(it), &m); err != nil {
				t.Fatal(err)
			}
			v := 0
			fmt.Sscan(m["bal"]["N"], &v)
			sum += v
			count++
		}
		return sum, count
	}
	wait := func(table string) bool {
		for end := time.Now().Add(40 * time.Second); time.Now().Before(end); time.Sleep(30 * time.Millisecond) {
			d, err := e.client.DescribeTable(ctx, &dynamodb.DescribeTableInput{TableName: aws.String(table)})
			if err != nil {
				t.Errorf("%s: %v", table, err)
				return false
			}
			if d.Table.TableStatus == ddb.TableStatusActive {
				return true
			}
		}
		t.Errorf("%s not ACTIVE", table)
		return false
	}
	check := func(what, table string) {
		if !wait(table) {
			return
		}
		if sum, count := total(table); sum != accounts*initial {
			t.Errorf("%s: total %d over %d accounts, want %d", what, sum, count, accounts*initial)
		}
	}

	nb, np := 0, 0
	for i, end := 0, time.Now().Add(25*time.Second); time.Now().Before(end); i++ {
		if i%2 == 0 {
			cb, err := e.client.CreateBackup(ctx, &dynamodb.CreateBackupInput{TableName: aws.String("str"), BackupName: aws.String("b1x")})
			if err != nil {
				t.Errorf("CreateBackup: %v", err)
				continue
			}
			arn := cb.BackupDetails.BackupArn
			st := ddb.BackupStatusCreating
			for lim := time.Now().Add(30 * time.Second); st == ddb.BackupStatusCreating && time.Now().Before(lim); time.Sleep(20 * time.Millisecond) {
				d, err := e.client.DescribeBackup(ctx, &dynamodb.DescribeBackupInput{BackupArn: arn})
				if err != nil {
					t.Errorf("DescribeBackup: %v", err)
					break
				}
				st = d.BackupDescription.BackupDetails.BackupStatus
			}
			if st != ddb.BackupStatusAvailable {
				t.Errorf("backup %s", st)
				continue
			}
			target := fmt.Sprintf("bak-%d", i)
			if _, err := e.client.RestoreTableFromBackup(ctx, &dynamodb.RestoreTableFromBackupInput{BackupArn: arn, TargetTableName: &target}); err != nil {
				t.Errorf("RestoreTableFromBackup: %v", err)
				continue
			}
			check("backup "+target, target)
			nb++
			continue
		}
		d := e.pitr("str")
		if d.EarliestRestorableDateTime == nil {
			continue
		}
		lo := d.EarliestRestorableDateTime.Add(time.Second)
		if !lo.Before(*d.LatestRestorableDateTime) {
			lo = *d.LatestRestorableDateTime
		}
		target := fmt.Sprintf("pit-%d", i)
		if err := e.restoreAt("str", target, lo); err != nil {
			if c, _ := apiErr(err); c != "InvalidRestoreTimeException" {
				t.Errorf("restore: %v", err)
			}
			time.Sleep(200 * time.Millisecond)
			continue
		}
		check("point in time "+target, target)
		np++
	}
	close(stop)
	wg.Wait()
	e.db.SetFaults(nil)
	check("table", "str")
	time.Sleep(margin + 1500*time.Millisecond)
	if _, err := e.client.RestoreTableToPointInTime(ctx, &dynamodb.RestoreTableToPointInTimeInput{SourceTableName: aws.String("str"), TargetTableName: aws.String("last"), UseLatestRestorableTime: aws.Bool(true)}); err != nil {
		t.Errorf("last restore: %v", err)
	} else if wait("last") {
		diff(t, "last point", e.scanAll("last"), e.scanAll("str"))
	}
	close(stopBg)
	bgwg.Wait()
	e.db.SetFaults(nil)
	t.Logf("%d transfers, %d cancelled, %d failed, %d slower than the margin; %d backups, %d points restored; faults: %d unknown, %d timeouts, %d conflicts, %d restarts, %d marker hits",
		moves.Load(), cancels.Load(), other.Load(), slow.Load(), nb, np, f.InjectedUnknown.Load(), f.InjectedTimeouts.Load(), f.InjectedConflicts.Load(), f.InjectedRestarts.Load(), f.MarkerHits.Load())
}
