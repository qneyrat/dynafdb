package backup_test

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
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

// round advances the clock by one second and runs ops random writes from 8
// goroutines (disjoint keys), then returns the round's time and the model
// after it.
func (w *writer) round(t *testing.T, ops int, seed uint64) (time.Time, map[string]string) {
	t.Helper()
	w.e.clock.Add(time.Second)
	at := w.e.clock.Now()
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for gi := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(seed, uint64(gi)))
			for range ops / 8 {
				i := gi + 8*rng.IntN(w.n/8)
				if err := w.op(rng, fmt.Sprintf("k%04d", i)); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	select {
	case err := <-errs:
		t.Fatal(err)
	default:
	}
	return at, w.snapshot()
}

func (e *env) enablePITR(table string, days int32) {
	e.t.Helper()
	spec := &ddb.PointInTimeRecoverySpecification{PointInTimeRecoveryEnabled: aws.Bool(true)}
	if days > 0 {
		spec.RecoveryPeriodInDays = aws.Int32(days)
	}
	r, err := e.client.UpdateContinuousBackups(context.Background(), &dynamodb.UpdateContinuousBackupsInput{TableName: aws.String(table), PointInTimeRecoverySpecification: spec})
	if err != nil {
		e.t.Fatal(err)
	}
	if r.ContinuousBackupsDescription.PointInTimeRecoveryDescription.PointInTimeRecoveryStatus != ddb.PointInTimeRecoveryStatusEnabled {
		e.t.Fatalf("UpdateContinuousBackups = %+v", r.ContinuousBackupsDescription.PointInTimeRecoveryDescription)
	}
}

func (e *env) pitr(table string) *ddb.PointInTimeRecoveryDescription {
	e.t.Helper()
	r, err := e.client.DescribeContinuousBackups(context.Background(), &dynamodb.DescribeContinuousBackupsInput{TableName: aws.String(table)})
	if err != nil {
		e.t.Fatal(err)
	}
	return r.ContinuousBackupsDescription.PointInTimeRecoveryDescription
}

func (e *env) restoreAt(source, target string, at time.Time) error {
	_, err := e.client.RestoreTableToPointInTime(context.Background(), &dynamodb.RestoreTableToPointInTimeInput{
		SourceTableName: aws.String(source), TargetTableName: aws.String(target), RestoreDateTime: aws.Time(at)})
	return err
}

// TestPITRRestoreIsExact enables point-in-time recovery while writers run
// (the base copy reads many versions, small steps), keeps writing in timed
// rounds, then restores several points in time and compares each restored
// table with the model of that time, item by item, and its GSI.
func TestPITRRestoreIsExact(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{StepItems: 1, StepRecords: 50, Segments: 4, CutMargin: 2 * time.Second})
	e.createSimple("pit")
	w := &writer{e: e, table: "pit", n: 600, model: map[string]map[string]ddb.AttributeValue{}}
	_, _ = w.round(t, 1200, 1)

	e.enablePITR("pit", 0)
	if d := e.pitr("pit"); d.EarliestRestorableDateTime != nil || *d.RecoveryPeriodInDays != 35 {
		t.Fatalf("before the base: %+v", d)
	}
	stop := e.runner(1)
	type point struct {
		at    time.Time
		model map[string]string
	}
	var points []point
	// Rounds while the base is copied, until it is ready.
	during := 0
	var d *ddb.PointInTimeRecoveryDescription
	for k := 0; ; k++ {
		at, m := w.round(t, 80, uint64(k+10))
		points = append(points, point{at, m})
		if d = e.pitr("pit"); d.EarliestRestorableDateTime != nil {
			break
		}
		during++
		if k > 500 {
			t.Fatal("base not ready")
		}
	}
	stop()
	t.Logf("%d rounds of writes during the base copy", during)
	if during < 3 {
		t.Fatalf("only %d rounds during the base copy: the fuzzy copy was not exercised", during)
	}
	earliest := *d.EarliestRestorableDateTime
	// More rounds after the base, then let them age past the 5 minutes.
	for k := range 3 {
		at, m := w.round(t, 160, uint64(k+1000))
		points = append(points, point{at, m})
	}
	e.clock.Add(6 * time.Minute)
	e.runJobs()

	restored := 0
	for i, p := range points {
		at := p.at.Add(500 * time.Millisecond)
		if at.Before(earliest) || i%3 != 0 && i < len(points)-4 {
			continue
		}
		target := fmt.Sprintf("pit-%d", i)
		if err := e.restoreAt("pit", target, at); err != nil {
			t.Fatal(err)
		}
		if st, rs := e.status(target); st != "CREATING" || rs == nil || !rs.RestoreDateTime.Equal(at.Truncate(time.Millisecond)) || rs.SourceBackupArn != nil {
			t.Fatalf("%s: %s %+v", target, st, rs)
		}
		e.runJobs()
		diff(t, target, e.scanAll(target), p.model)
		checkGSI(t, e, target, p.model)
		restored++
	}
	if restored < 4 {
		t.Fatalf("only %d points restorable (earliest %v)", restored, earliest)
	}
	// The export entry point reads the same state.
	last := points[len(points)-2]
	got := map[string]string{}
	err := e.srv.Backup().ReadTableAt(ctx, "pit", last.at.Add(500*time.Millisecond), func(it types.Item) error {
		b, err := json.Marshal(it)
		if err != nil {
			return err
		}
		got[keyOf(map[string]ddb.AttributeValue{"pk": s(it["pk"].S)})] = string(b)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	diff(t, "ReadTableAt", got, last.model)
	t.Logf("%d points in time restored exactly", restored)

	// The latest restorable time holds every write (all are older than 5 min).
	if _, err := e.client.RestoreTableToPointInTime(ctx, &dynamodb.RestoreTableToPointInTimeInput{SourceTableName: aws.String("pit"),
		TargetTableName: aws.String("pit-latest"), UseLatestRestorableTime: aws.Bool(true)}); err != nil {
		t.Fatal(err)
	}
	e.runJobs()
	diff(t, "latest", e.scanAll("pit-latest"), w.snapshot())

	// Outside the window.
	e.wantErr(e.restoreAt("pit", "pit-x", earliest.Add(-time.Second)), "InvalidRestoreTimeException", "")
	e.wantErr(e.restoreAt("pit", "pit-x", e.clock.Now()), "InvalidRestoreTimeException", "")
	e.wantErr(e.restoreAt("nope", "pit-x", earliest), "SourceTableNotFoundException", "")
	e.wantErr(e.restoreAt("pit", "pit-0x", earliest), "", "") // fine: in the window
	e.wantErr(e.restoreAt("pit-latest", "pit-y", earliest), "PointInTimeRecoveryUnavailableException", "")
	e.wantErr(e.restoreAt("pit", "pit-latest", earliest), "TableAlreadyExistsException", "")
	e.runJobs()

	// Disabling drops the journal and the base.
	if _, err := e.client.UpdateContinuousBackups(ctx, &dynamodb.UpdateContinuousBackupsInput{TableName: aws.String("pit"),
		PointInTimeRecoverySpecification: &ddb.PointInTimeRecoverySpecification{PointInTimeRecoveryEnabled: aws.Bool(false)}}); err != nil {
		t.Fatal(err)
	}
	if d := e.pitr("pit"); d.PointInTimeRecoveryStatus != ddb.PointInTimeRecoveryStatusDisabled || d.EarliestRestorableDateTime != nil {
		t.Fatalf("disabled: %+v", d)
	}
	e.wantErr(e.restoreAt("pit", "pit-z", earliest), "PointInTimeRecoveryUnavailableException", "")
	tb, err := e.cat.Get(ctx, "pit")
	if err != nil {
		t.Fatal(err)
	}
	if n, err := backup.JournalKeys(ctx, e.srv.Backup(), tb.ID); err != nil || n != 0 {
		t.Fatalf("journal after disable: %d keys, %v", n, err)
	}
}

// TestPITRCompaction folds the journal older than the recovery window into
// the base (one "day" is 20 s here) and checks that restores inside the
// window stay exact and that the window start moves.
func TestPITRCompaction(t *testing.T) {
	e := newEnv(t, backup.Config{StepItems: 7, StepRecords: 7, Segments: 4, CutMargin: 2 * time.Second, Day: 20 * time.Second, CompactEvery: time.Second, LatestLag: time.Second})
	e.createSimple("cmp")
	w := &writer{e: e, table: "cmp", n: 200, model: map[string]map[string]ddb.AttributeValue{}}
	_, _ = w.round(t, 400, 1)
	e.enablePITR("cmp", 1)
	e.runJobs()
	type point struct {
		at    time.Time
		model map[string]string
	}
	var points []point
	for k := range 40 {
		at, m := w.round(t, 80, uint64(k+10))
		points = append(points, point{at, m})
	}
	before := e.pitr("cmp").EarliestRestorableDateTime
	tb, err := e.cat.Get(context.Background(), "cmp")
	if err != nil {
		t.Fatal(err)
	}
	keysBefore, err := backup.JournalKeys(context.Background(), e.srv.Backup(), tb.ID)
	if err != nil {
		t.Fatal(err)
	}
	e.clock.Add(2 * time.Second)
	// The maintenance job (scheduled every minute) starts a compaction to
	// now - 20 s.
	if _, err := e.q.Enqueue(context.Background(), backup.KindMaintain, nil, nil); err != nil {
		t.Fatal(err)
	}
	e.runJobs()
	after := e.pitr("cmp").EarliestRestorableDateTime
	if !after.After(*before) {
		t.Fatalf("earliest restorable did not move: %v then %v", before, after)
	}
	keysAfter, err := backup.JournalKeys(context.Background(), e.srv.Backup(), tb.ID)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("earliest restorable %v -> %v, journal %d -> %d keys", before.Sub(points[0].at), after.Sub(points[0].at), keysBefore, keysAfter)
	if keysAfter*2 > keysBefore || keysAfter == 0 {
		t.Fatalf("compaction left %d of %d journal keys", keysAfter, keysBefore)
	}
	restored := 0
	for i, p := range points {
		at := p.at.Add(500 * time.Millisecond)
		if at.Before(*after) || i%5 != 0 && i != len(points)-1 {
			if at.Before(*after) {
				e.wantErr(e.restoreAt("cmp", "cmp-old", at), "InvalidRestoreTimeException", "")
			}
			continue
		}
		target := fmt.Sprintf("cmp-%d", i)
		if err := e.restoreAt("cmp", target, at); err != nil {
			t.Fatal(err)
		}
		e.runJobs()
		diff(t, target, e.scanAll(target), p.model)
		restored++
	}
	if restored < 2 {
		t.Fatalf("restored %d points", restored)
	}
}

// TestPITRCutIsTransactional restores, on the real clock, points in time
// taken while TransactWriteItems move units between accounts in different
// journal shards: every restored table must hold the initial total (a cut
// per shard, or by record time, would split transactions). Transfers
// commit before every point and between points, and each restored state
// differs from the base (all accounts at the initial balance) and from
// the previous point's: the cuts fall inside the window of transfers, not
// all at the base's end.
func TestPITRCutIsTransactional(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{Now: time.Now, LatestLag: time.Second, CutMargin: 500 * time.Millisecond})
	e.eng.Now = time.Now
	e.createSimple("trf")
	const accounts, initial = 64, 1000
	for i := range accounts {
		if _, err := e.client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("trf"),
			Item: map[string]ddb.AttributeValue{"pk": s(fmt.Sprintf("a%02d", i)), "bal": n(fmt.Sprint(initial))}}); err != nil {
			t.Fatal(err)
		}
	}
	e.enablePITR("trf", 0)
	e.runJobs()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var moves atomic.Int64
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(g), 99))
			for {
				select {
				case <-stop:
					return
				default:
				}
				a, b := rng.IntN(accounts), rng.IntN(accounts)
				if a == b {
					continue
				}
				x := fmt.Sprint(1 + rng.IntN(9))
				upd := func(k, v string) ddb.TransactWriteItem {
					return ddb.TransactWriteItem{Update: &ddb.Update{TableName: aws.String("trf"), Key: map[string]ddb.AttributeValue{"pk": s(k)},
						UpdateExpression: aws.String("ADD bal :v"), ExpressionAttributeValues: map[string]ddb.AttributeValue{":v": n(v)}}}
				}
				_, err := e.client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []ddb.TransactWriteItem{
					upd(fmt.Sprintf("a%02d", a), "-"+x), upd(fmt.Sprintf("a%02d", b), x)}})
				if err == nil {
					moves.Add(1)
				}
			}
		}()
	}
	var points []time.Time
	var movesAt []int64 // transfers committed by each point (at least)
	for range 4 {
		time.Sleep(400 * time.Millisecond)
		movesAt = append(movesAt, moves.Load())
		points = append(points, time.Now())
	}
	time.Sleep(300 * time.Millisecond)
	close(stop)
	wg.Wait()
	time.Sleep(1500 * time.Millisecond) // past LatestLag
	t.Logf("%d transfers, %v by the points", moves.Load(), movesAt)
	for i, m := range movesAt {
		if m == 0 || i > 0 && m <= movesAt[i-1] {
			t.Fatalf("transfers by the points %v: want some before each point and between points", movesAt)
		}
	}
	initialState := fmt.Sprint(initial)
	var prev map[string]string
	for i, at := range points {
		target := fmt.Sprintf("trf-%d", i)
		if err := e.restoreAt("trf", target, at); err != nil {
			t.Fatal(err)
		}
		e.runJobs()
		total, count, moved := 0, 0, 0
		state := e.scanAll(target)
		for _, it := range state {
			var m map[string]map[string]string
			if err := json.Unmarshal([]byte(it), &m); err != nil {
				t.Fatal(err)
			}
			var v int
			fmt.Sscan(m["bal"]["N"], &v)
			total += v
			count++
			if m["bal"]["N"] != initialState {
				moved++
			}
		}
		if count != accounts || total != accounts*initial {
			t.Fatalf("%s: %d accounts, total %d, want %d and %d", target, count, total, accounts, accounts*initial)
		}
		if moved == 0 {
			t.Fatalf("%s: every account at its initial balance: the cut is the base's, before any transfer", target)
		}
		if prev != nil && fmt.Sprint(state) == fmt.Sprint(prev) {
			t.Fatalf("%s: same state as the previous point, with transfers committed between them", target)
		}
		prev = state
	}
}
