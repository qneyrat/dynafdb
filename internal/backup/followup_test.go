package backup_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/qneyrat/dynafdb/internal/backup"
	"github.com/qneyrat/dynafdb/internal/jobs"
	"github.com/qneyrat/dynafdb/internal/types"
)

// The maintenance schedule is Single: while a pass is stuck (its job
// PENDING, a step that never commits), the periods that pass enqueue no
// other maintenance job (before, one per period, each ending at once on
// the pass record).
func TestMaintainScheduleSingle(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{})
	e.q.Now = e.clock.Now
	var sched *jobs.Schedule
	for _, s := range e.reg.Schedules() {
		if s.Kind == backup.KindMaintain {
			sched = &s
		}
	}
	if sched == nil || !sched.Single {
		t.Fatalf("maintenance schedule %+v, want Single", sched)
	}
	real, _ := e.reg.Lookup(backup.KindMaintain)
	reg := jobs.NewRegistry()
	reg.Register(backup.KindMaintain, jobs.Handler{MaxFailures: 1000,
		Step: func(c context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
			if task.Steps >= 1 {
				return jobs.Step{}, jobs.ErrLeaseLost // stuck: the job stays PENDING
			}
			return real.Step(c, tr, task)
		}})
	reg.Schedule(*sched)
	r := &jobs.Runner{Queue: e.q, Registry: reg, Owner: "stuck"}
	for range 5 {
		_, _ = r.RunOnce(ctx)
		e.clock.Add(sched.Every + time.Second)
	}
	list, err := e.q.List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, j := range list {
		if j.Kind == backup.KindMaintain {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("%d maintenance jobs after 5 periods behind a stuck pass, want 1", n)
	}
}

// A PITR base copy whose job fails (or is aborted) no longer leaves PITR
// enabled and never restorable: the next maintenance pass starts a new
// copy into a new base, which becomes ready; restores then work. A retry
// of the old job afterwards changes nothing.
func TestBaseCopyJobFailure(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{StepItems: 3, Segments: 2})
	putItems := func(table string, from, to int) {
		t.Helper()
		for i := from; i < to; i++ {
			if _, err := e.client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(table),
				Item: map[string]ddb.AttributeValue{"pk": s(fmt.Sprintf("k%02d", i)), "v": n(fmt.Sprint(i))}}); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, how := range []string{"failed", "aborted"} {
		table := "base-" + how
		e.createSimple(table)
		putItems(table, 0, 20)
		e.enablePITR(table, 0)
		tb, err := e.cat.Get(ctx, table)
		if err != nil {
			t.Fatal(err)
		}
		before, err := backup.PITRState(ctx, e.srv.Backup(), tb.ID)
		if err != nil {
			t.Fatal(err)
		}
		var old string
		if how == "failed" {
			e.failKind(backup.KindBaseCopy)
			old = e.job(backup.KindBaseCopy, jobs.StatusFailed)
		} else {
			old = e.abortKind(backup.KindBaseCopy)
		}
		if old != before.BaseJob {
			t.Fatalf("%s: base job %s, PITR state records %q", how, old, before.BaseJob)
		}
		putItems(table, 20, 30) // journaled: the new copy and the journal hold them
		e.maintain()
		after, err := backup.PITRState(ctx, e.srv.Backup(), tb.ID)
		if err != nil {
			t.Fatal(err)
		}
		if !after.BaseReady || after.Base == before.Base || after.BaseJob != "" {
			t.Fatalf("%s: after maintenance %+v (before %+v), want a new base, ready", how, after, before)
		}
		if d := e.pitr(table); d.EarliestRestorableDateTime == nil {
			t.Fatalf("%s: not restorable: %+v", how, d)
		}
		// A retry of the old job ends at once without touching the state.
		if _, err := e.q.Retry(ctx, old); err != nil {
			t.Fatal(err)
		}
		e.runJobs()
		if again, err := backup.PITRState(ctx, e.srv.Backup(), tb.ID); err != nil || again.Base != after.Base || !again.BaseReady {
			t.Fatalf("%s: after retrying the old job %+v %v", how, again, err)
		}
	}
	e.clock.Add(6 * time.Minute) // past LatestLag
	for _, how := range []string{"failed", "aborted"} {
		table := "base-" + how
		if _, err := e.client.RestoreTableToPointInTime(ctx, &dynamodb.RestoreTableToPointInTimeInput{SourceTableName: aws.String(table),
			TargetTableName: aws.String(table + "-r"), UseLatestRestorableTime: aws.Bool(true)}); err != nil {
			t.Fatal(err)
		}
		e.runJobs()
		want := e.scanAll(table)
		if len(want) != 30 {
			t.Fatalf("%s: %d items in the source", how, len(want))
		}
		diff(t, table+"-r", e.scanAll(table+"-r"), want)
	}
}

// A base copy that fails every time is not restarted at every maintenance
// pass: the first restart is at once, the next ones wait twice as long
// each time (1 min, 2 min, ...). The PITR state counts the restarts and
// keeps the last failure, which a restore's
// PointInTimeRecoveryUnavailableException reports; a copy that ends clears
// all of it.
func TestBaseCopyRestartBackoff(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{StepItems: 3, Segments: 2})
	const table = "base-backoff"
	e.createSimple(table)
	for i := range 10 {
		if _, err := e.client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(table),
			Item: map[string]ddb.AttributeValue{"pk": s(fmt.Sprintf("k%02d", i))}}); err != nil {
			t.Fatal(err)
		}
	}
	e.enablePITR(table, 0)
	tb, err := e.cat.Get(ctx, table)
	if err != nil {
		t.Fatal(err)
	}
	state := func() *backup.PITR {
		t.Helper()
		st, err := backup.PITRState(ctx, e.srv.Backup(), tb.ID)
		if err != nil {
			t.Fatal(err)
		}
		return st
	}
	maintainOnly := func() { // a pass; the copy it may start stays pending
		t.Helper()
		if _, err := e.q.Enqueue(ctx, backup.KindMaintain, nil, nil); err != nil {
			t.Fatal(err)
		}
		e.runOnly(backup.KindMaintain)
	}
	failed := func() int {
		t.Helper()
		list, err := e.q.List(ctx)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for _, j := range list {
			if j.Kind == backup.KindBaseCopy && j.Status == jobs.StatusFailed {
				n++
			}
		}
		return n
	}
	// pass fails the current copy, runs one maintenance pass and checks
	// whether it restarted the copy.
	restarts := 0
	pass := func(wantRestart bool) {
		t.Helper()
		before := state()
		e.failKind(backup.KindBaseCopy)
		maintainOnly()
		after := state()
		if after.BaseReady || !strings.Contains(after.BaseError, before.BaseJob) {
			t.Fatalf("after the failure of %s: %+v", before.BaseJob, after)
		}
		if !wantRestart {
			if after.BaseJob != before.BaseJob || after.BaseRestarts != restarts || e.job(backup.KindBaseCopy, jobs.StatusPending) != "" {
				t.Fatalf("restarted within the backoff: %+v (before %+v)", after, before)
			}
			return
		}
		restarts++
		next := e.clock.Now().Add(time.Minute << (restarts - 1))
		if after.BaseJob == before.BaseJob || after.Base == before.Base || after.BaseRestarts != restarts ||
			after.BaseRetryMs != next.UnixMilli() || e.job(backup.KindBaseCopy, jobs.StatusPending) != after.BaseJob {
			t.Fatalf("restart %d: %+v (before %+v), want a new copy, next attempt at %v", restarts, after, before, next)
		}
	}
	pass(true) // first restart: at once
	pass(false)
	if n := failed(); n != 2 {
		t.Fatalf("%d FAILED base copies, want 2", n)
	}
	// The restore says that the base copy failed and when it is tried
	// again, not why: the cause (job ID, internal error) is not the
	// client's.
	if state().BaseError == "" {
		t.Fatal("setup: no BaseError")
	}
	err = e.restoreAt(table, table+"-r", e.clock.Now())
	if c, m := apiErr(err); c != "PointInTimeRecoveryUnavailableException" || !strings.Contains(m, "base copy failed") || strings.Contains(m, "injected failure") || strings.Contains(m, state().BaseError) {
		t.Fatalf("restore during the backoff: %s %q", c, m)
	}
	e.clock.Add(time.Minute)
	pass(true) // 1 min after the first restart
	e.clock.Add(time.Minute)
	pass(false) // the second waits 2 min
	e.clock.Add(time.Minute)
	maintainOnly()
	if st := state(); st.BaseRestarts != 3 || e.job(backup.KindBaseCopy, jobs.StatusPending) != st.BaseJob {
		t.Fatalf("2 min after the second restart: %+v", st)
	}
	// This copy succeeds: the state is ready, the failure forgotten.
	e.runJobs()
	if st := state(); !st.BaseReady || st.BaseRestarts != 0 || st.BaseRetryMs != 0 || st.BaseError != "" {
		t.Fatalf("after a copy that ended: %+v", st)
	}
	if d := e.pitr(table); d.EarliestRestorableDateTime == nil {
		t.Fatalf("not restorable: %+v", d)
	}
}

// A failed base copy that waits for its restart (backoff) keeps its
// partial base: a retry of the job meanwhile resumes from its cursors and
// ends with a complete base. Both copies here fail after some progress;
// the restore of the latest time holds every item, all written before
// the enable (only the base has them).
func TestBaseCopyRetryDuringBackoff(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{StepItems: 2, Segments: 2})
	const table = "base-retry"
	e.createSimple(table)
	for i := range 40 {
		if _, err := e.client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(table),
			Item: map[string]ddb.AttributeValue{"pk": s(fmt.Sprintf("k%02d", i)), "v": n(fmt.Sprint(i))}}); err != nil {
			t.Fatal(err)
		}
	}
	e.enablePITR(table, 0)
	tb, err := e.cat.Get(ctx, table)
	if err != nil {
		t.Fatal(err)
	}
	state := func() *backup.PITR {
		t.Helper()
		st, err := backup.PITRState(ctx, e.srv.Backup(), tb.ID)
		if err != nil {
			t.Fatal(err)
		}
		return st
	}
	// failAfter runs the copy's real steps, then fails each task after 3
	// committed steps: the job ends FAILED with its cursors half-way.
	real, _ := e.reg.Lookup(backup.KindBaseCopy)
	failAfter := func() {
		t.Helper()
		reg := jobs.NewRegistry()
		reg.Register(backup.KindBaseCopy, jobs.Handler{MaxFailures: 1,
			Step: func(c context.Context, tr fdb.Transaction, task *jobs.Task) (jobs.Step, error) {
				if task.Steps >= 3 {
					return jobs.Step{}, errors.New("injected failure")
				}
				st, err := real.Step(c, tr, task)
				if st.Done {
					t.Fatalf("copy task %d done in %d steps: make the table larger", task.Index, task.Steps+1)
				}
				return st, err
			}})
		r := &jobs.Runner{Queue: e.q, Registry: reg, Owner: "partial"}
		for range 10 {
			if n, _ := r.RunOnce(ctx); n == 0 { // the failures are its errors
				break
			}
		}
		if e.job(backup.KindBaseCopy, jobs.StatusPending) != "" {
			t.Fatal("the copy did not fail")
		}
	}
	maintainOnly := func() {
		t.Helper()
		if _, err := e.q.Enqueue(ctx, backup.KindMaintain, nil, nil); err != nil {
			t.Fatal(err)
		}
		e.runOnly(backup.KindMaintain)
	}
	failAfter()
	maintainOnly() // first restart, at once
	first := state()
	if first.BaseRestarts != 1 || first.BaseReady {
		t.Fatalf("after the first failure: %+v", first)
	}
	failAfter()
	maintainOnly() // within the backoff: no restart, the partial base stays
	if st := state(); st.BaseJob != first.BaseJob || st.Base != first.Base || st.BaseRestarts != 1 || st.BaseError == "" {
		t.Fatalf("within the backoff: %+v (after the restart %+v)", st, first)
	}
	if _, err := e.q.Retry(ctx, first.BaseJob); err != nil {
		t.Fatal(err)
	}
	e.runJobs()
	if st := state(); !st.BaseReady || st.Base != first.Base || st.BaseRestarts != 0 || st.BaseError != "" {
		t.Fatalf("after the retry: %+v", st)
	}
	e.clock.Add(6 * time.Minute) // past LatestLag
	if _, err := e.client.RestoreTableToPointInTime(ctx, &dynamodb.RestoreTableToPointInTimeInput{SourceTableName: aws.String(table),
		TargetTableName: aws.String(table + "-r"), UseLatestRestorableTime: aws.Bool(true)}); err != nil {
		t.Fatal(err)
	}
	e.runJobs()
	want := e.scanAll(table)
	if len(want) != 40 {
		t.Fatalf("%d items in the source", len(want))
	}
	diff(t, table+"-r", e.scanAll(table+"-r"), want)
}

// MaterializeAt's pin has a lease. A reader that died leaves a pin that
// blocks compactions only until its lease expires; a pin from a version
// without leases gets a long grace. A live read whose steps renew the
// lease survives any number of maintenance passes over more than the
// lease, and stays exact; one whose pin expired fails instead of reading
// a base a compaction moved.
func TestReadPinLease(t *testing.T) {
	ctx := context.Background()
	lease := time.Minute
	e := newEnv(t, backup.Config{StepItems: 2, Segments: 2, LatestLag: time.Second, CutMargin: 2 * time.Second,
		Day: 20 * time.Second, CompactEvery: time.Second, ReadPinLease: lease})
	e.createSimple("rpin")
	model := map[string]string{}
	put := func(i, v int) {
		t.Helper()
		if _, err := e.client.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("rpin"),
			Item: map[string]ddb.AttributeValue{"pk": s(fmt.Sprintf("k%02d", i)), "v": n(fmt.Sprint(v))}}); err != nil {
			t.Fatal(err)
		}
		model[fmt.Sprintf("k%02d", i)] = fmt.Sprint(v)
	}
	for i := range 30 {
		put(i, 0)
	}
	e.enablePITR("rpin", 1)
	e.runJobs()
	tb, err := e.cat.Get(ctx, "rpin")
	if err != nil {
		t.Fatal(err)
	}
	bk := e.srv.Backup()
	pins := func() map[string]bool {
		t.Helper()
		st, err := backup.PITRState(ctx, bk, tb.ID)
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]bool{}
		for p := range st.Pins {
			out[p] = true
		}
		return out
	}
	earliest := func() time.Time {
		t.Helper()
		d := e.pitr("rpin")
		if d.EarliestRestorableDateTime == nil {
			t.Fatal("not restorable")
		}
		return *d.EarliestRestorableDateTime
	}

	// A dead reader: no compaction while its lease runs, one after.
	dead, err := backup.PinForRead(ctx, bk, tb.ID, false)
	if err != nil {
		t.Fatal(err)
	}
	e.clock.Add(30 * time.Second) // the window (20 s) is past the base
	put(1, 1)
	first := earliest()
	e.maintain()
	if !pins()[dead] || !earliest().Equal(first) {
		t.Fatalf("within its lease: pins %v, earliest %v then %v", pins(), first, earliest())
	}
	e.clock.Add(lease)
	e.maintain()
	if pins()[dead] || !earliest().After(first) {
		t.Fatalf("lease expired: pins %v, earliest %v then %v (want the pin gone and a compaction)", pins(), first, earliest())
	}

	// A pin without a lease (an earlier version's): an hour of grace.
	legacy, err := backup.PinForRead(ctx, bk, tb.ID, true)
	if err != nil {
		t.Fatal(err)
	}
	e.maintain()
	e.clock.Add(2 * lease)
	e.maintain()
	if !pins()[legacy] {
		t.Fatal("a pin without a lease removed before its grace")
	}
	e.clock.Add(time.Hour)
	e.maintain()
	if pins()[legacy] {
		t.Fatal("a pin without a lease kept after its grace")
	}

	// A live read: each step moves the clock by most of the lease and runs
	// a maintenance pass; the read renews its lease and stays exact.
	for i := range 30 {
		put(i, 2)
	}
	e.clock.Add(2 * time.Second)
	at := e.clock.Now().Add(-1500 * time.Millisecond)
	want := map[string]string{}
	for k, v := range model {
		want[k] = v
	}
	e.clock.Add(time.Second)
	put(3, 3) // after the read's time
	steps := 0
	backup.AfterFillStep(bk, func() {
		steps++
		e.clock.Add(lease * 3 / 4)
		put(4, 100+steps) // keeps the window moving: maintenance would compact
		e.maintain()
	})
	got := map[string]string{}
	if err := bk.ReadTableAt(ctx, "rpin", at, func(it types.Item) error {
		got[it["pk"].S] = it["v"].N
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	backup.AfterFillStep(bk, nil)
	if steps < 10 {
		t.Fatalf("only %d steps: the read was not long", steps)
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("ReadTableAt over %d steps = %v, want %v", steps, got, want)
	}
	if len(pins()) != 0 {
		t.Fatalf("pins left: %v", pins())
	}

	// A read that stalls past its lease: the pass removes its pin, the
	// next step fails.
	e.maintain()
	e.clock.Add(2 * time.Second)
	at = e.clock.Now().Add(-1500 * time.Millisecond)
	stalled := false
	backup.AfterFillStep(bk, func() {
		if !stalled {
			stalled = true
			e.clock.Add(lease + time.Second)
			e.maintain()
		}
	})
	err = bk.ReadTableAt(ctx, "rpin", at, func(types.Item) error { return nil })
	backup.AfterFillStep(bk, nil)
	if !errors.Is(err, backup.ErrReadPinExpired) {
		t.Fatalf("stalled read: %v, want ErrReadPinExpired", err)
	}
	if len(pins()) != 0 {
		t.Fatalf("pins left: %v", pins())
	}
}

// PrepareCut (exports) takes a time up to LatestRestorableDateTime, as the
// restores: a more recent time has no stable cut yet.
func TestPrepareCutWindow(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, backup.Config{LatestLag: time.Second})
	e.createSimple("pcut")
	e.enablePITR("pcut", 0)
	e.runJobs()
	e.clock.Add(time.Minute)
	now := e.clock.Now()
	for _, at := range []time.Time{now, now.Add(-500 * time.Millisecond)} {
		_, err := e.srv.Backup().PrepareCut(ctx, "pcut", &at)
		var we *backup.WindowError
		if !errors.As(err, &we) || !we.Latest.Equal(now.Add(-time.Second)) {
			t.Fatalf("PrepareCut(now - %v) = %v, want a WindowError up to now - LatestLag", now.Sub(at), err)
		}
	}
	at := now.Add(-time.Second)
	if c, err := e.srv.Backup().PrepareCut(ctx, "pcut", &at); err != nil || !c.At.Equal(at) {
		t.Fatalf("PrepareCut(latest) = %+v, %v", c, err)
	}
	if _, err := e.srv.Backup().PrepareCut(ctx, "pcut", nil); err != nil {
		t.Fatalf("PrepareCut(nil: the read version) = %v", err)
	}
}
