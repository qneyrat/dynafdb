// Package jobs runs background work on FoundationDB (plan §4.11): GSI
// backfill, TTL sweeps, stream purge, marker GC, table drops. Work is
// persisted, cut into tasks (key ranges), taken by leases and recorded
// step by step, so any worker can take over from another that died.
//
// # API
//
//	reg := jobs.NewRegistry()
//	reg.Register("index.backfill", jobs.Handler{
//		Step: func(ctx context.Context, tr fdb.Transaction, t *jobs.Task) (jobs.Step, error) {
//			// work from t.Cursor (nil at first) within t.Begin..t.End,
//			// a bounded amount (well under the 5 s transaction limit)
//			return jobs.Step{Cursor: next, State: s, Done: next == nil}, nil
//		},
//		OnComplete: func(ctx context.Context, tr fdb.Transaction, j *jobs.Job) error {
//			// runs in the transaction that finishes the last task
//		},
//	})
//	q, _ := jobs.NewQueue(ctx, db)
//	id, _ := q.EnqueueTx(tr, "index.backfill", params, ranges) // or q.Enqueue(ctx, ...)
//	r := &jobs.Runner{Queue: q, Registry: reg}
//	go r.Run(ctx)                                            // worker role
//
// Kinds are namespaced by package ("catalog.drop-table",
// "index.backfill", "ttl.sweep", "streams.purge", "idem.marker-gc").
// Params is any JSON value; ranges are [begin, end) pairs of raw keys (a
// job without ranges has one task with nil bounds).
//
// # Guarantees
//
// Each step is one transaction that
//
//  1. reads the task's lease and fails with ErrLeaseLost unless this worker
//     (Owner) holds it with the same epoch and it has not expired;
//  2. calls Handler.Step, whose writes join the transaction;
//  3. stores the returned Cursor and State, renews the lease, and, for the
//     last step, marks the task done, counts it on the job and runs
//     OnComplete when it was the last task.
//
// So the work of a step and its progress commit together: a step is
// applied at most once, a resumed task starts exactly after the last
// committed step, and a worker that lost its lease (expired, or taken over
// with a higher epoch) cannot commit anything (TestZombieCannotCommit).
// Step may run again on FDB retries: it must have no effect outside tr.
//
// A step returning an error (not an FDB error) counts a failure on the task
// and releases the lease; after Handler.MaxFailures (default 5) the job is
// FAILED and its tasks are no longer taken. A worker stopping (context
// cancelled) is not a failure: its lease simply expires.
//
// # Leases
//
// A lease is (owner, epoch, expiry). Runner.Lease (default 10 s) is the
// time a task stays taken without progress; every step renews it. Expiry
// uses the workers' wall clocks (Unix milliseconds): FDB versions are not a
// usable clock (an idle 7.4 cluster advanced about 430 000 versions per
// second when measured), so worker clocks must agree within a small
// fraction of the lease (NTP).
//
// # Layout
//
// In the cell's "jobs" directory: ('j', id) job, ('t', id, i) task,
// ('q', id, i) pending marker (what runners scan), ('l', id, i) lease.
// Job IDs start with the creation time in hexadecimal nanoseconds, so
// older jobs are taken first. Finished jobs stay (status DONE, FAILED or
// ABORTED) until Queue.Delete or the 24 h prune; dynafdbctl jobs list
// shows them.
//
// # Operator actions (admin.go)
//
// Queue.Tasks lists the tasks of a job (dynafdbctl jobs show). Queue.Retry
// puts a FAILED or ABORTED job back: in one transaction, status PENDING,
// and every task not done gets its failures reset, its pending marker back
// and its lease cleared; Cursor and State are kept, so each task resumes
// after its last committed step and nothing is applied twice
// (TestRetryFailedJob). Queue.Abort stops a PENDING or FAILED job: status
// ABORTED, pending markers and leases cleared. A worker in the middle of a
// step read the job in that step's transaction, so its commit conflicts,
// the retry sees ABORTED and the step ends with ErrLeaseLost: nothing of
// the job commits after Abort (TestAbortRunningJob). Aborting only stops
// the job: what it was building stays as it is (an index.backfill leaves
// its GSI CREATING, a ttl.backfill its TTL ENABLING; index.Abort and
// ttl.Service.Reset deal with those). Runbooks: docs/ops.md.
//
// # Runner
//
// Runner.Run scans the pending markers (snapshot read), claims tasks of
// registered kinds (Concurrency at a time, default 4) and runs each to the
// end; it idles Poll (default 1 s) when nothing was started. RunOnce runs
// what it can take, sequentially, once (tests, tools).
//
// Runner.Observer, optional, receives a StepEvent after every step (job
// kind, duration of the step's transaction loop, whether the task
// finished, the error: the handler's, ErrLeaseLost, an FDB error or the
// context's); Runner.Active is the number of tasks running. Package obs
// turns them into metrics.
package jobs
